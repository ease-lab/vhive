// MIT License
//
// Copyright (c) 2023 Georgiy Lebedev, Dmitrii Ustiugov, Plamen Petrov and vHive team
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package ctriface

import (
	"context"
	stderrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/vhive-serverless/vhive/snapshotting"
	"github.com/vhive-serverless/vhive/uffd_handler"

	log "github.com/sirupsen/logrus"

	"github.com/containerd/containerd"
	"github.com/containerd/containerd/cio"
	"github.com/containerd/containerd/containers"
	"github.com/containerd/containerd/namespaces"
	"github.com/containerd/containerd/oci"

	"github.com/firecracker-microvm/firecracker-containerd/proto" // note: from the original repo
	"github.com/firecracker-microvm/firecracker-containerd/runtime/firecrackeroci"
	"github.com/pkg/errors"

	_ "google.golang.org/grpc/codes"  //tmp
	_ "google.golang.org/grpc/status" //tmp

	"github.com/go-multierror/multierror"
	"github.com/vhive-serverless/vhive/metrics"
	"github.com/vhive-serverless/vhive/misc"

	_ "github.com/davecgh/go-spew/spew" //tmp
)

// StartVMResponse is the response returned by StartVM
// TODO: Integrate response with non-cri API
type StartVMResponse struct {
	// VMID is the ID of the VM (acquired from shim pool)
	VMID string
	// GuestIP is the IP of the guest MicroVM
	GuestIP string
}

const (
	testImageName = "ghcr.io/ease-lab/helloworld:var_workload"
	baseSnapDir   = "/tmp/vhive_base_snaps"
)

func withNamespace(ctx context.Context, snapshotter, vmID string) context.Context {
	if snapshotter == "proxy" {
		// http-address-resolver assumes that the containerd namespace is the VM ID
		// https://github.com/firecracker-microvm/firecracker-containerd/tree/main/snapshotter#address-resolver-agent
		return namespaces.WithNamespace(ctx, vmID)
	}
	return namespaces.WithNamespace(ctx, namespaceName)
}

// StartVM Boots a VM if it does not exist
// The VM ID is acquired from the shim pool and returned in the response
func (o *Orchestrator) StartVM(ctx context.Context, imageName string) (*StartVMResponse, *metrics.Metric, error) {
	return o.StartVMWithEnvironment(ctx, imageName, []string{}, []string{})
}

func (o *Orchestrator) StartVMWithEnvironment(ctx context.Context, imageName string, environmentVariables, args []string) (_ *StartVMResponse, _ *metrics.Metric, retErr error) {
	var (
		startVMMetric *metrics.Metric = metrics.NewMetric()
		tStart        time.Time
	)

	// Acquire a VM ID from the shim pool
	vmID, err := o.AcquireShimFromPool(ctx)
	if err != nil {
		log.WithError(err).Error("failed to acquire VM ID from shim pool")
		return nil, nil, err
	}

	logger := log.WithFields(log.Fields{"vmID": vmID, "image": imageName})
	logger.Debug("StartVM: Received StartVM")

	// Release shim on error
	defer func() {
		if retErr != nil {
			if err := o.ReleaseShimToPool(ctx, vmID); err != nil {
				logger.WithError(err).Error("failed to release shim to pool after failure")
			}
		}
	}()

	vm, err := o.vmPool.Allocate(vmID)
	if err != nil {
		logger.Error("failed to allocate VM in VM pool")
		return nil, nil, err
	}

	defer func() {
		// Free the VM from the pool if function returns error
		if retErr != nil {
			if err := o.vmPool.Free(vmID); err != nil {
				logger.WithError(err).Errorf("failed to free VM from pool after failure")
			}
		}
	}()

	ctx = withNamespace(ctx, o.snapshotter, vmID)

	// With remote snapshotters, we first create the VM and then pull the image, since the snapshotter lives inside the VM
	if o.snapshotter != "proxy" {
		tStart = time.Now()
		if vm.Image, err = o.getImage(ctx, imageName); err != nil {
			return nil, nil, errors.Wrapf(err, "Failed to get/pull image")
		}
		startVMMetric.MetricMap[metrics.GetImage] = metrics.ToUS(time.Since(tStart))
	}

	tStart = time.Now()
	conf := o.getVMConfig(vm)
	_, err = o.fcClient.CreateVM(ctx, conf)
	startVMMetric.MetricMap[metrics.FcCreateVM] = metrics.ToUS(time.Since(tStart))
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to create the microVM in firecracker-containerd")
	}

	defer func() {
		if retErr != nil {
			if _, err := o.fcClient.StopVM(ctx, &proto.StopVMRequest{VMID: vmID}); err != nil {
				logger.WithError(err).Errorf("failed to stop firecracker-containerd VM after failure")
			}
		}
	}()

	if o.snapshotter == "proxy" {
		tStart = time.Now()
		if _, err = o.fcClient.SetVMMetadata(ctx, &proto.SetVMMetadataRequest{
			VMID:     vmID,
			Metadata: o.GetDockerCredentials(),
		}); err != nil {
			logger.WithError(err).Error("failed to set VM metadata")
			return nil, nil, errors.Wrap(err, "failed to set VM metadata")
		}

		if vm.Image, err = o.getImage(ctx, imageName); err != nil {
			// fmt.Scanf("\n")
			return nil, nil, errors.Wrapf(err, "Failed to get/pull image")
		}
		startVMMetric.MetricMap[metrics.GetImage] = metrics.ToUS(time.Since(tStart))
	}

	// fmt.Scanf("\n")

	logger.Debug("StartVM: Creating a new container")

	specOpts := []oci.SpecOpts{
		oci.WithEnv(environmentVariables),
		firecrackeroci.WithVMID(vmID),
		firecrackeroci.WithVMNetwork,
	}
	if o.snapshotter == "proxy" {
		// We can't use the regular oci.WithImageConfig from containerd because it will attempt to get UIDs and GIDs from inside the
		// container by mounting the container's filesystem. With remote snapshotters, that filesystem is inside a VM and inaccessible to the host.
		// The firecrackeroci variation instructs the firecracker-containerd agent that runs inside the VM to perform those UID/GID lookups because
		// it has access to the container's filesystem
		specOpts = append(specOpts, firecrackeroci.WithVMLocalImageConfig(*vm.Image))
	} else {
		specOpts = append(specOpts, oci.WithImageConfig(*vm.Image))
	}
	if len(args) > 0 {
		specOpts = append(specOpts, func(ctx context.Context, client oci.Client, c *containers.Container, s *oci.Spec) error {
			if s.Process != nil {
				s.Process.Args = append(s.Process.Args, args...)
			}
			return nil
		})
	}

	tStart = time.Now()
	container, err := o.client.NewContainer(
		ctx,
		vm.ContainerSnapKey,
		containerd.WithSnapshotter(o.snapshotter),
		containerd.WithNewSnapshot(vm.ContainerSnapKey, *vm.Image),
		containerd.WithNewSpec(specOpts...),
		containerd.WithRuntime("aws.firecracker", nil),
	)
	startVMMetric.MetricMap[metrics.NewContainer] = metrics.ToUS(time.Since(tStart))
	vm.Container = &container
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to create a container")
	}

	defer func() {
		if retErr != nil {
			if err := container.Delete(ctx, containerd.WithSnapshotCleanup); err != nil {
				logger.WithError(err).Errorf("failed to delete container after failure")
			}
		}
	}()

	iologger := NewWorkloadIoWriter(vmID)
	o.workloadIo.Store(vmID, &iologger)
	logger.Debug("StartVM: Creating a new task")
	tStart = time.Now()
	task, err := container.NewTask(ctx, cio.NewCreator(cio.WithStreams(os.Stdin, iologger, iologger)))
	startVMMetric.MetricMap[metrics.NewTask] = metrics.ToUS(time.Since(tStart))
	vm.Task = &task
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to create a task")
	}

	defer func() {
		if retErr != nil {
			if _, err := task.Delete(ctx); err != nil {
				logger.WithError(err).Errorf("failed to delete task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Waiting for the task to get ready")
	tStart = time.Now()
	ch, err := task.Wait(ctx)
	startVMMetric.MetricMap[metrics.TaskWait] = metrics.ToUS(time.Since(tStart))
	vm.TaskCh = ch
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to wait for a task")
	}

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Starting the task")
	tStart = time.Now()
	if err := task.Start(ctx); err != nil {
		return nil, nil, errors.Wrap(err, "failed to start a task")
	}
	startVMMetric.MetricMap[metrics.TaskStart] = metrics.ToUS(time.Since(tStart))

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	if err := os.MkdirAll(o.getVMBaseDir(vmID), 0777); err != nil {
		logger.Error("Failed to create VM base dir")
		return nil, nil, err
	}

	logger.Debug("Successfully started a VM")

	return &StartVMResponse{VMID: vmID, GuestIP: vm.GetIP()}, startVMMetric, nil
}

func (o *Orchestrator) PrepareBaseSnapshot(ctx context.Context) (_ *snapshotting.Snapshot, retErr error) {
	if o.snapshotter != "proxy" {
		return nil, errors.New("base snapshot can be prepared only with proxy snapshotter")
	}

	defer o.snapshotManager.PrepareBaseSnapshotChunks()

	base_snap_name := "base"

	if snp, err := o.snapshotManager.AcquireSnapshot(base_snap_name); err == nil {
		log.Infoln("Base snapshot already local:", filepath.Join(baseSnapDir, base_snap_name))
		return snp, err
	}

	if ok, err := o.snapshotManager.SnapshotExists(base_snap_name); err == nil && ok { // remote case
		log.Debugf("Pulling base snap from remote")
		snap, err := o.snapshotManager.DownloadSnapshot(base_snap_name)
		if err != nil {
			log.Errorf("DownloadSnapshot error is %v", err)
		}
		if snap == nil {
			log.Errorf("DownloadSnapshot snap is nil without error!")
		}

		// o.snapshotManager.Get

		time.Sleep(100 * time.Millisecond) // the snap would be persisted in background, wait a bit
		return snap, err
	}

	log.Infoln("Creating base snapshot in:", filepath.Join(baseSnapDir, base_snap_name))

	// Acquire a VM ID from the shim pool
	vmID, err := o.AcquireShimFromPool(ctx)
	if err != nil {
		log.WithError(err).Error("failed to acquire VM ID from shim pool")
		return nil, err
	}

	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("starting VM for base snapshot")

	vm, err := o.vmPool.Allocate(vmID)
	if err != nil {
		logger.Error("failed to allocate VM in VM pool")
		return nil, err
	}

	defer func() {
		// Free the VM from the pool if function returns error
		if retErr != nil {
			if err := o.vmPool.Free(vmID); err != nil {
				logger.WithError(err).Errorf("failed to free VM from pool after failure")
			}
		}
	}()

	ctx = withNamespace(ctx, o.snapshotter, vmID)
	conf := o.getVMConfig(vm)
	_, err = o.fcClient.CreateVM(ctx, conf)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create the microVM in firecracker-containerd")
	}

	defer func() {
		if retErr != nil {
			if _, err := o.fcClient.StopVM(ctx, &proto.StopVMRequest{VMID: vmID}); err != nil {
				logger.WithError(err).Errorf("failed to stop firecracker-containerd VM after failure")
			}
		}
	}()

	o.PauseVM(ctx, vmID)
	snp, err := o.snapshotManager.InitSnapshot(base_snap_name, "")
	if err != nil && strings.Contains(err.Error(), "Snapshot") && strings.Contains(err.Error(), "already exists") {
		return snp, nil
	}
	o.CreateSnapshot(ctx, vmID, snp)
	o.snapshotManager.CommitSnapshot(base_snap_name)
	if err := o.snapshotManager.UploadSnapshot(base_snap_name); err != nil {
		log.Errorf("upload error: %v", err)
	}

	o.StopSingleVM(ctx, vmID)

	return snp, nil
}

func (o *Orchestrator) StartWithBaseSnapshot(ctx context.Context, imageName string, environmentVariables, args []string) (_ *StartVMResponse, retErr error) {
	if o.snapshotter != "proxy" {
		return nil, errors.New("base snapshot can be prepared only with proxy snapshotter")
	}

	snap, err := o.PrepareBaseSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	logger := log.WithFields(log.Fields{"image": imageName})
	logger.Debug("StartVM: Received StartVM with base snapshot")

	// Start the VM with the base snapshot
	resp, _, err := o.LoadSnapshot(ctx, snap, false, false)
	if err != nil {
		return nil, err
	}
	vmID := resp.VMID // Get the VM ID from the response
	logger = log.WithFields(log.Fields{"vmID": vmID, "image": imageName})
	ctx = withNamespace(ctx, o.snapshotter, vmID)

	if _, err = o.fcClient.SetVMMetadata(ctx, &proto.SetVMMetadataRequest{
		VMID:     vmID,
		Metadata: o.GetDockerCredentials(),
	}); err != nil {
		logger.WithError(err).Error("failed to set VM metadata")
		fmt.Scanf("\n")
		return nil, errors.Wrap(err, "failed to set VM metadata")
	}

	vm, err := o.vmPool.GetVM(vmID)
	if err != nil {
		return nil, err
	}

	if vm.Image, err = o.getImage(ctx, imageName); err != nil {
		fmt.Scanf("\n")
		return nil, errors.Wrapf(err, "Failed to get/pull image")
	}

	// fmt.Scanf("\n")

	logger.Debug("StartVM: Creating a new container")

	specOpts := []oci.SpecOpts{
		oci.WithEnv(environmentVariables),
		firecrackeroci.WithVMID(vmID),
		firecrackeroci.WithVMNetwork,
	}
	// We can't use the regular oci.WithImageConfig from containerd because it will attempt to get UIDs and GIDs from inside the
	// container by mounting the container's filesystem. With remote snapshotters, that filesystem is inside a VM and inaccessible to the host.
	// The firecrackeroci variation instructs the firecracker-containerd agent that runs inside the VM to perform those UID/GID lookups because
	// it has access to the container's filesystem
	specOpts = append(specOpts, firecrackeroci.WithVMLocalImageConfig(*vm.Image))
	if len(args) > 0 {
		specOpts = append(specOpts, func(ctx context.Context, client oci.Client, c *containers.Container, s *oci.Spec) error {
			if s.Process != nil {
				s.Process.Args = append(s.Process.Args, args...)
			}
			return nil
		})
	}

	container, err := o.client.NewContainer(
		ctx,
		vm.ContainerSnapKey,
		containerd.WithSnapshotter(o.snapshotter),
		containerd.WithNewSnapshot(vm.ContainerSnapKey, *vm.Image),
		containerd.WithNewSpec(specOpts...),
		containerd.WithRuntime("aws.firecracker", nil),
	)
	vm.Container = &container
	if err != nil {
		return nil, errors.Wrap(err, "failed to create a container")
	}

	defer func() {
		if retErr != nil {
			if err := container.Delete(ctx, containerd.WithSnapshotCleanup); err != nil {
				logger.WithError(err).Errorf("failed to delete container after failure")
			}
		}
	}()

	iologger := NewWorkloadIoWriter(vmID)
	o.workloadIo.Store(vmID, &iologger)
	logger.Debug("StartVM: Creating a new task")
	task, err := container.NewTask(ctx, cio.NewCreator(cio.WithStreams(os.Stdin, iologger, iologger)))
	vm.Task = &task
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create a task")
	}

	defer func() {
		if retErr != nil {
			if _, err := task.Delete(ctx); err != nil {
				logger.WithError(err).Errorf("failed to delete task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Waiting for the task to get ready")
	ch, err := task.Wait(ctx)
	vm.TaskCh = ch
	if err != nil {
		return nil, errors.Wrap(err, "failed to wait for a task")
	}

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Starting the task")
	if err := task.Start(ctx); err != nil {
		return nil, errors.Wrap(err, "failed to start a task")
	}

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	if err := os.MkdirAll(o.getVMBaseDir(vmID), 0777); err != nil {
		logger.Error("Failed to create VM base dir")
		return nil, err
	}

	logger.Debug("Successfully started a VM")

	return &StartVMResponse{GuestIP: vm.GetIP(), VMID: vmID}, nil
}

func stripImageName(imageName string) string {
	imageName = strings.TrimSpace(imageName)
	if imageName == "" {
		return ""
	}

	// drop digest if present
	if at := strings.Index(imageName, "@"); at != -1 {
		imageName = imageName[:at]
	}

	// remove tag: only treat trailing ":" as tag if it's after the last "/"
	lastSlash := strings.LastIndex(imageName, "/")
	lastColon := strings.LastIndex(imageName, ":")
	if lastColon > lastSlash {
		imageName = imageName[:lastColon]
	}

	// return the last path component (drop registry and owner)
	if idx := strings.LastIndex(imageName, "/"); idx != -1 {
		return imageName[idx+1:]
	}
	return imageName
}

func (o *Orchestrator) prepareImageSnapshot(ctx context.Context, vmID, imageName string) (_ *snapshotting.Snapshot, retErr error) {
	if o.snapshotter != "proxy" {
		return nil, errors.New("base snapshot can be prepared only with proxy snapshotter")
	}

	snapName := "image-snap-prep-" + stripImageName(imageName)
	vmID = "tmp-" + vmID

	if _, err := os.Stat(filepath.Join(baseSnapDir, snapName, "info_file")); err == nil {
		log.Infoln("Snapshot already exists:", filepath.Join(baseSnapDir, snapName))
		snp := snapshotting.NewSnapshot(snapName, baseSnapDir, "")
		err = snp.LoadSnapInfo(filepath.Join(baseSnapDir, snapName, "info_file"))
		return snp, err
	}

	snap, err := o.PrepareBaseSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	logger := log.WithFields(log.Fields{"vmID": vmID, "image": imageName})
	logger.Debug("StartVM: Received StartVM")

	// Start the VM with the base snapshot
	resp, _, err := o.LoadSnapshot(ctx, snap, false, true)
	if err != nil {
		return nil, err
	}
	vmID = resp.VMID // Get the VM ID from the response (override temporary vmID)
	logger = log.WithFields(log.Fields{"vmID": vmID, "image": imageName})
	_, err = o.ResumeVM(ctx, vmID)
	if err != nil {
		return nil, err
	}
	ctx = withNamespace(ctx, o.snapshotter, vmID)

	if _, err = o.fcClient.SetVMMetadata(ctx, &proto.SetVMMetadataRequest{
		VMID:     vmID,
		Metadata: o.GetDockerCredentials(),
	}); err != nil {
		logger.WithError(err).Error("failed to set VM metadata")
		fmt.Scanf("\n")
		return nil, errors.Wrap(err, "failed to set VM metadata")
	}

	vm, err := o.vmPool.GetVM(vmID)
	if err != nil {
		return nil, err
	}

	if vm.Image, err = o.getImage(ctx, imageName); err != nil {
		fmt.Scanf("\n")
		return nil, errors.Wrapf(err, "Failed to get/pull image")
	}

	o.PauseVM(ctx, vmID)
	snp := snapshotting.NewSnapshot(snapName, baseSnapDir, "")
	snp.CreateSnapDir()
	o.CreateSnapshot(ctx, vmID, snp)

	o.StopSingleVM(ctx, vmID)

	return snp, nil
}

func (o *Orchestrator) StartWithImageSnapshot(ctx context.Context, vmID, imageName string, environmentVariables []string) (_ *StartVMResponse, retErr error) {
	snap, err := o.prepareImageSnapshot(ctx, vmID, imageName)
	if err != nil {
		return nil, err
	}

	logger := log.WithFields(log.Fields{"vmID": vmID, "image": imageName})

	// Start the VM with the base snapshot
	resp, _, err := o.LoadSnapshot(ctx, snap, false, true)
	if err != nil {
		return nil, err
	}
	vmID = resp.VMID // Get the VM ID from the response
	logger = log.WithFields(log.Fields{"vmID": vmID, "image": imageName})
	_, err = o.ResumeVM(ctx, vmID)
	if err != nil {
		return nil, err
	}
	ctx = withNamespace(ctx, o.snapshotter, vmID)

	logger.Debug("StartVM: Creating a new container")

	vm, err := o.vmPool.GetVM(vmID)
	if err != nil {
		return nil, err
	}

	// Calls pull for the second time to get a proper reference to the image to start container from
	if vm.Image, err = o.getImage(ctx, imageName); err != nil {
		fmt.Scanf("\n")
		return nil, errors.Wrapf(err, "Failed to get/pull image")
	}
	specOpts := []oci.SpecOpts{
		oci.WithEnv(environmentVariables),
		firecrackeroci.WithVMID(vmID),
		firecrackeroci.WithVMNetwork,
	}
	// We can't use the regular oci.WithImageConfig from containerd because it will attempt to get UIDs and GIDs from inside the
	// container by mounting the container's filesystem. With remote snapshotters, that filesystem is inside a VM and inaccessible to the host.
	// The firecrackeroci variation instructs the firecracker-containerd agent that runs inside the VM to perform those UID/GID lookups because
	// it has access to the container's filesystem
	specOpts = append(specOpts, firecrackeroci.WithVMLocalImageConfig(*vm.Image))

	container, err := o.client.NewContainer(
		ctx,
		vm.ContainerSnapKey,
		containerd.WithSnapshotter(o.snapshotter),
		containerd.WithNewSnapshot(vm.ContainerSnapKey, *vm.Image),
		containerd.WithNewSpec(specOpts...),
		containerd.WithRuntime("aws.firecracker", nil),
	)
	vm.Container = &container
	if err != nil {
		return nil, errors.Wrap(err, "failed to create a container")
	}

	defer func() {
		if retErr != nil {
			if err := container.Delete(ctx, containerd.WithSnapshotCleanup); err != nil {
				logger.WithError(err).Errorf("failed to delete container after failure")
			}
		}
	}()

	iologger := NewWorkloadIoWriter(vmID)
	o.workloadIo.Store(vmID, &iologger)
	logger.Debug("StartVM: Creating a new task")
	task, err := container.NewTask(ctx, cio.NewCreator(cio.WithStreams(os.Stdin, iologger, iologger)))
	vm.Task = &task
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create a task")
	}

	defer func() {
		if retErr != nil {
			if _, err := task.Delete(ctx); err != nil {
				logger.WithError(err).Errorf("failed to delete task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Waiting for the task to get ready")
	ch, err := task.Wait(ctx)
	vm.TaskCh = ch
	if err != nil {
		return nil, errors.Wrap(err, "failed to wait for a task")
	}

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	logger.Debug("StartVM: Starting the task")
	if err := task.Start(ctx); err != nil {
		return nil, errors.Wrap(err, "failed to start a task")
	}

	defer func() {
		if retErr != nil {
			if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
				logger.WithError(err).Errorf("failed to kill task after failure")
			}
		}
	}()

	if err := os.MkdirAll(o.getVMBaseDir(vmID), 0777); err != nil {
		logger.Error("Failed to create VM base dir")
		return nil, err
	}

	logger.Debug("Successfully started a VM")

	return &StartVMResponse{GuestIP: vm.GetIP()}, nil
}

// StopSingleVM Shuts down a VM
// Note: VMs are not quisced before being stopped
func (o *Orchestrator) StopSingleVM(ctx context.Context, vmID string) error {
	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Orchestrator received StopVM")

	ctx = withNamespace(ctx, o.snapshotter, vmID)
	vm, err := o.vmPool.GetVM(vmID)
	if err != nil {
		if _, ok := err.(*misc.NonExistErr); ok {
			logger.Panic("StopVM: VM does not exist")
		}
		logger.Panic("StopVM: GetVM() failed for an unknown reason")

	}

	logger = log.WithFields(log.Fields{"vmID": vmID})

	// FIXME (gh-818)
	//if !vm.SnapBooted {
	//	time.Sleep(3 * time.Second)
	//	task := *vm.Task
	//	if err := task.Kill(ctx, syscall.SIGKILL); err != nil {
	//		logger.WithError(err).Error("Failed to kill the task")
	//		return err
	//	}
	//
	//	<-vm.TaskCh
	//	//FIXME: Seems like some tasks need some extra time to die Issue#15, lr_training
	//	time.Sleep(500 * time.Millisecond)
	//
	//	if _, err := task.Delete(ctx); err != nil {
	//		logger.WithError(err).Error("failed to delete task")
	//		return err
	//	}
	//
	//	container := *vm.Container
	//	if err := container.Delete(ctx, containerd.WithSnapshotCleanup); err != nil {
	//		logger.WithError(err).Error("failed to delete container")
	//		return err
	//	}
	//}

	uffd_handler.StopTraceCollection(fmt.Sprintf("/tmp/%s.uffd.sock", vmID))

	if _, err := o.fcClient.StopVM(ctx, &proto.StopVMRequest{VMID: vmID}); err != nil {
		logger.WithError(err).Error("failed to stop firecracker-containerd VM")
	}

	if err := o.vmPool.Free(vmID); err != nil {
		logger.Error("failed to free VM from VM pool")
		return err
	}

	// if err := o.shimPool.ReleaseShim(ctx, vmID); err != nil {
	// 	logger.Error("failed to release shim to shim pool")
	// 	return err
	// }

	o.workloadIo.Delete(vmID)

	if vm.SnapBooted && o.snapshotter == "devmapper" {
		if err := o.devMapper.RemoveDeviceSnapshot(ctx, vm.ContainerSnapKey); err != nil {
			logger.Error("failed to deactivate container snapshot")
			return err
		}
	}

	logger.Debug("Stopped VM successfully")

	return nil
}

func (o *Orchestrator) getImage(ctx context.Context, imageName string) (*containerd.Image, error) {
	// Images cannot be marked as cached if using remote snapshotters because they are pulled inside the VM
	return o.imageManager.GetImage(ctx, imageName, o.snapshotter != "proxy")
}

func (o *Orchestrator) getVMConfig(vm *misc.VM) *proto.CreateVMRequest {
	kernelArgs := "ro noapic reboot=k panic=1 acpi=off pci=off nomodules systemd.log_color=false systemd.journald.forward_to_console systemd.unit=firecracker.target init=/sbin/overlay-init tsc=reliable quiet ipv6.disable=1 console=ttyS0"

	return &proto.CreateVMRequest{
		VMID:           vm.ID,
		TimeoutSeconds: 100,
		KernelArgs:     kernelArgs,
		MachineCfg: &proto.FirecrackerMachineConfiguration{
			VcpuCount:  1,
			MemSizeMib: 512,
		},
		NetworkInterfaces: []*proto.FirecrackerNetworkInterface{{
			AllowMMDS: true,
			StaticConfig: &proto.StaticNetworkConfiguration{
				MacAddress:  vm.GetMacAddress(),
				HostDevName: vm.GetHostDevName(),
				IPConfig: &proto.IPConfiguration{
					PrimaryAddr: vm.GetPrimaryAddr(),
					GatewayAddr: vm.GetGatewayAddr(),
					Nameservers: o.dns,
				},
			},
		}},
		NetNS: vm.GetNetworkNamespace(),
	}
}

// StopActiveVMs Shuts down all active VMs
func (o *Orchestrator) StopActiveVMs() error {
	var vmGroup sync.WaitGroup
	for vmID, vm := range o.vmPool.GetVMMap() {
		vmGroup.Add(1)
		logger := log.WithFields(log.Fields{"vmID": vmID})
		go func(vmID string, vm *misc.VM) {
			defer vmGroup.Done()
			err := o.StopSingleVM(context.Background(), vmID)
			if err != nil {
				logger.Warn(err)
			}
		}(vmID, vm)
	}

	log.Info("waiting for goroutines")
	vmGroup.Wait()
	log.Info("waiting done")

	log.Info("Closing fcClient")
	o.fcClient.Close()
	log.Info("Closing containerd client")
	o.client.Close()

	return nil
}

// PauseVM Pauses a VM
func (o *Orchestrator) PauseVM(ctx context.Context, vmID string) error {
	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Orchestrator received PauseVM")

	ctx = withNamespace(ctx, o.snapshotter, vmID)

	if _, err := o.fcClient.PauseVM(ctx, &proto.PauseVMRequest{VMID: vmID}); err != nil {
		logger.WithError(err).Error("failed to pause the VM")
		return err
	}

	return nil
}

// ResumeVM Resumes a VM
func (o *Orchestrator) ResumeVM(ctx context.Context, vmID string) (*metrics.Metric, error) {
	var (
		resumeVMMetric *metrics.Metric = metrics.NewMetric()
		tStart         time.Time
	)

	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Orchestrator received ResumeVM")

	ctx = withNamespace(ctx, o.snapshotter, vmID)

	tStart = time.Now()
	if _, err := o.fcClient.ResumeVM(ctx, &proto.ResumeVMRequest{VMID: vmID}); err != nil {
		logger.WithError(err).Error("failed to resume the VM")
		return nil, err
	}
	resumeVMMetric.MetricMap[metrics.FcResume] = metrics.ToUS(time.Since(tStart))

	return resumeVMMetric, nil
}

// CreateSnapshot Creates a snapshot of a VM
func (o *Orchestrator) CreateSnapshot(ctx context.Context, vmID string, snap *snapshotting.Snapshot) error {
	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Orchestrator received CreateSnapshot")

	ctx = withNamespace(ctx, o.snapshotter, vmID)

	req := &proto.CreateSnapshotRequest{
		VMID:         vmID,
		SnapshotPath: snap.GetSnapshotFilePath(),
		MemFilePath:  snap.GetMemFilePath(),
	}

	if _, err := o.fcClient.CreateSnapshot(ctx, req); err != nil {
		logger.WithError(err).Error("failed to create snapshot of the VM")
		return err
	}

	vm, err := o.vmPool.GetVM(vmID)
	if err != nil {
		return err
	}

	if o.snapshotter == "devmapper" {
		patchFilePath := snap.GetPatchFilePath()
		logger = log.WithFields(log.Fields{"vmID": vmID, "patchFilePath": patchFilePath})
		logger.Debug("Creating patch file with disk state difference")
		if err := o.devMapper.CreatePatch(ctx, patchFilePath, vm.ContainerSnapKey, *vm.Image); err != nil {
			logger.WithError(err).Error("failed to create container patch file")
			return err
		}
	}

	logger = log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Serializing snapshot info")
	if err := snap.SerializeSnapInfo(); err != nil {
		logger.WithError(err).Error("failed to serialize snapshot info")
		return err
	}

	return nil
}

// LoadSnapshot Loads a snapshot of a VM
// The VM ID is acquired from the shim pool and returned in the response
func (o *Orchestrator) LoadSnapshot(ctx context.Context, snap *snapshotting.Snapshot, enableDiffSnapshots, skipUPF bool) (_ *StartVMResponse, _ *metrics.Metric, retErr error) {
	var (
		loadSnapshotMetric   *metrics.Metric = metrics.NewMetric()
		tStart               time.Time
		loadErr, activateErr error
		loadDone             = make(chan int)
	)

	// Acquire a VM ID from the shim pool
	vmID, err := o.AcquireShimFromPool(ctx)
	if err != nil {
		log.WithError(err).Error("failed to acquire VM ID from shim pool")
		return nil, nil, err
	}

	logger := log.WithFields(log.Fields{"vmID": vmID})
	logger.Debug("Orchestrator received LoadSnapshot")

	// Release shim on error
	defer func() {
		if retErr != nil {
			if err := o.ReleaseShimToPool(ctx, vmID); err != nil {
				logger.WithError(err).Error("failed to release shim to pool after failure")
			}
		}
	}()

	ctx = withNamespace(ctx, o.snapshotter, vmID)

	vm, err := o.vmPool.Allocate(vmID)
	if err != nil {
		logger.Error("failed to allocate VM in VM pool")
		return nil, nil, err
	}

	defer func() {
		if retErr != nil {
			if err := o.vmPool.Free(vmID); err != nil {
				logger.WithError(err).Errorf("failed to free VM from pool after failure")
			}
		}
	}()

	conf := o.getVMConfig(vm)
	conf.LoadSnapshot = true
	if snap == nil {
		return nil, nil, errors.New("ERROR: snap is nil")
	}
	conf.SnapshotPath = snap.GetSnapshotFilePath()
	conf.MemFilePath = snap.GetMemFilePath()
	conf.EnableDiffSnapshots = enableDiffSnapshots

	if o.snapshotter == "devmapper" {
		if vm.Image, err = o.getImage(ctx, snap.GetImage()); err != nil {
			return nil, nil, errors.Wrapf(err, "Failed to get/pull image")
		}

		if err := o.devMapper.CreateDeviceSnapshotFromImage(ctx, vm.ContainerSnapKey, *vm.Image); err != nil {
			return nil, nil, errors.Wrapf(err, "creating container snapshot")
		}

		containerSnap, err := o.devMapper.GetDeviceSnapshot(ctx, vm.ContainerSnapKey)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "previously created container device does not exist")
		}

		if err := o.devMapper.RestorePatch(ctx, vm.ContainerSnapKey, snap.GetPatchFilePath()); err != nil {
			return nil, nil, errors.Wrapf(err, "unpacking patch into container snapshot")
		}

		conf.ContainerSnapshotPath = containerSnap.GetDevicePath()
	} else {
		// Create default stub drive: https://github.com/vhive-serverless/firecracker-containerd/blob/master/runtime/drive_handler.go#L58
		// Default path: /var/lib/firecracker-containerd/shim-base/<namespace>#<vmID>/ctrstub0 (https://github.com/vhive-serverless/firecracker-containerd/blob/master/internal/vm/dir.go#L52)
		namespace, ok := namespaces.Namespace(ctx)
		if !ok {
			namespace = vmID // use vmID as default namespace
		}
		stubPath := filepath.Join(
			"/var/lib/firecracker-containerd/shim-base",
			fmt.Sprintf("%s#%s", namespace, vmID),
			"ctrstub0",
		)

		if _, err := os.Stat(stubPath); os.IsNotExist(err) {
			// Create default stub drive
			if err := os.MkdirAll(filepath.Dir(stubPath), 0755); err != nil {
				return nil, nil, errors.Wrapf(err, "creating stub directory")
			}

			f, err := os.OpenFile(stubPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return nil, nil, err
			}
			defer func() {
				if err := f.Close(); err != nil {
					logger.WithError(err).Errorf("unexpected error during %v close", f.Name())
				}
			}()

			// Content is the stub drive ID (base32 encoded hash of "ctrstub0" = "MN2HE43UOVRDA")
			if _, err := f.WriteString("MN2HE43UOVRDA"); err != nil {
				return nil, nil, err
			}
		}
		conf.ContainerSnapshotPath = stubPath
	}

	if o.GetUPFEnabled() && !skipUPF {
		// stateCfg := manager.SnapshotStateCfg{
		// 	VMID:           vmID,
		// 	GuestMemPath:   snap.GetMemFilePath(),
		// 	BaseDir:        o.getVMBaseDir(vmID),
		// 	GuestMemSize:   int(conf.MachineCfg.MemSizeMib) * 1024 * 1024,
		// 	IsLazyMode:     o.isLazyMode,
		// 	VMMStatePath:   o.getSnapshotFile(vmID),
		// 	WorkingSetPath: o.getWorkingSetFile(vmID),
		// 	// FIXME (gh-807)
		// 	InstanceSockAddr: fmt.Sprintf("/tmp/%s.uffd.sock", vmID),
		// }
		// if err := o.memoryManager.RegisterVM(stateCfg); err != nil {
		// 	return nil, nil, errors.Wrap(err, "failed to register VM with memory manager")
		// 	// NOTE (Plamen): Potentially need a defer(DeregisteVM) here if RegisterVM is not last to execute
		// }
		// if err := o.memoryManager.FetchState(vmID); err != nil {
		// 	return nil, nil, err
		// }
		conf.MemFilePath = ""
		conf.MemBackend = &proto.MemoryBackend{
			BackendType: "Uffd",
			BackendPath: fmt.Sprintf("/tmp/%s.uffd.sock", vmID),
		}
		// if activateErr = o.memoryManager.Activate(vmID); activateErr != nil {
		// 	logger.Warn("Failed to activate VM in the memory manager", activateErr)
		// }
		uffdPrepareStart := time.Now()

		var (
			memData    []byte
			memRelease func()
			memErr     error
			memDur     time.Duration

			wsPages        []byte
			wsPagesRelease func()
			wsPagesErr     error
			wsPagesDur     time.Duration

			wsContent         []byte
			wsContentRelease  func()
			wsContentErr      error
			wsContentCompSize int64
			wsContentIsComp   bool
			wsContentSources  *snapshotting.WorkingSetContentSources
			wsSourcesRelease  func()
			wsSourcesErr      error
			wsSourcesDur      time.Duration
			hasWSPagesFile    bool
			fetchWorkingSet   = o.isWSPulling && snap.GetId() != "base"
			fetchWSCoalescing = fetchWorkingSet && o.isWSCoalescing
		)

		var prepareWG sync.WaitGroup
		prepareWG.Add(1)
		go func() {
			defer prepareWG.Done()
			start := time.Now()
			memData, memRelease, memErr = o.snapshotManager.GetUffdMemoryContentManaged(snap, o.isLazyMode)
			memDur = time.Since(start)
		}()

		if fetchWorkingSet {
			prepareWG.Add(1)
			go func() {
				defer prepareWG.Done()
				start := time.Now()
				wsPages, wsPagesRelease, wsPagesErr = o.snapshotManager.GetWorkingSetPagesManagedContext(ctx, snap)
				wsPagesDur = time.Since(start)
			}()

			if fetchWSCoalescing {
				prepareWG.Add(1)
				go func() {
					defer prepareWG.Done()
					start := time.Now()
					wsContentSources, wsSourcesRelease, wsSourcesErr = o.snapshotManager.GetWorkingSetContentSourcesManagedContext(ctx, snap)
					if wsContentSources == nil && wsSourcesErr == nil {
						wsContent, wsContentRelease, wsContentCompSize, wsContentIsComp, wsContentErr = o.snapshotManager.GetWorkingSetContentManagedContext(ctx, snap)
					}
					wsSourcesDur = time.Since(start)
				}()
			}
		}

		prepareWG.Wait()

		loadSnapshotMetric.MetricMap[metrics.GetUffdMemoryContent] = metrics.ToUS(memDur)
		if fetchWorkingSet {
			loadSnapshotMetric.MetricMap[metrics.GetWorkingSetPages] = metrics.ToUS(wsPagesDur)
		}

		prepareErr := errors.Wrap(memErr, "loading memory content for UFFD")
		if fetchWSCoalescing && o.snapshotManager.RequiresCompressedWorkingSet(snap) {
			wsErr := stderrors.Join(wsPagesErr, wsSourcesErr, wsContentErr)
			prepareErr = stderrors.Join(prepareErr, errors.Wrap(wsErr, "loading required compressed working set"))
		}
		if prepareErr != nil {
			for _, release := range []func(){memRelease, wsPagesRelease, wsSourcesRelease, wsContentRelease} {
				if release != nil {
					release()
				}
			}
			return nil, nil, prepareErr
		}

		releaseAll := func() {
			if memRelease != nil {
				memRelease()
			}
		}

		memPathForTrace := snap.GetMemFilePath()
		if o.isLazyMode {
			memPathForTrace = snap.GetRecipeFilePath()
		}

		if fetchWorkingSet {
			if wsPagesErr != nil {
				logger.Warnf("Failed to get working set pages: %v", wsPagesErr)
				wsPages = nil
			} else {
				hasWSPagesFile = true
				prevRelease := releaseAll
				releaseAll = func() {
					if wsPagesRelease != nil {
						wsPagesRelease()
					}
					prevRelease()
				}
			}

			if fetchWSCoalescing {
				if wsSourcesErr != nil {
					logger.Warnf("Failed to get split working set content: %v", wsSourcesErr)
					wsContentSources = nil
				}
				if wsContentErr != nil {
					logger.Warnf("Failed to get fallback working set content: %v", wsContentErr)
					wsContent = nil
				}
				if wsSourcesRelease != nil {
					prevRelease := releaseAll
					releaseAll = func() {
						wsSourcesRelease()
						prevRelease()
					}
				}
				if wsContentRelease != nil {
					prevRelease := releaseAll
					releaseAll = func() {
						wsContentRelease()
						prevRelease()
					}
				}

				if wsContentSources != nil {
					// Prefer split content sources when available.
					wsContent = nil
				}
				loadSnapshotMetric.MetricMap[metrics.GetWorkingSetContent] = metrics.ToUS(wsSourcesDur)
			}
		}

		loadSnapshotMetric.MetricMap[metrics.UffdPrepareDelay] = metrics.ToUS(time.Since(uffdPrepareStart))
		go func() {
			err := uffd_handler.StartUffdHandler(
				fmt.Sprintf("/tmp/%s.uffd.sock", vmID),
				memData,
				memPathForTrace+".touched",
				wsPages,
				wsContent,
				wsContentCompSize,
				wsContentIsComp,
				wsContentSources,
				o.isLazyMode,
				o.snapshotManager,
				o.threads,
				releaseAll,
			)
			if err != nil {
				logger.Error("Failed to start UFFD handler: ", err)
			} else if o.isWSRecording && snap.GetId() != "base" {
				if hasWSPagesFile {
					logger.Debugf("Updating WS pages files with new accesses for snap %s after UFFD handler finished", snap.GetId())
					o.snapshotManager.UpdateWorkingSet(snap.GetId(), memPathForTrace+".touched")
				} else {
					logger.Debugf("Uploading WS file for snap %s after UFFD handler finished", snap.GetId())
					os.Rename(memPathForTrace+".touched", snap.GetWSFilePath())
					o.snapshotManager.UploadWorkingSet(snap.GetId())
					// o.snapshotManager.DeleteSnapshot(snap.GetId())
					// o.snapshotManager.CleanChunks()
				}
			}
		}()
		// time.Sleep(time.Second)
	} else {
		conf.MemBackend = &proto.MemoryBackend{
			BackendType: "File",
			BackendPath: conf.MemFilePath,
		}
		conf.MemFilePath = ""
	}

	tStart = time.Now()

	go func() {
		defer close(loadDone)

		if _, loadErr = o.fcClient.CreateVM(ctx, conf); loadErr != nil {
			logger.Error("Failed to load snapshot of the VM: ", loadErr)
			logger.Errorf("snapFilePath: %s, memFilePath: %s, containerSnapshotPath: %s", snap.GetSnapshotFilePath(), snap.GetMemFilePath(), conf.ContainerSnapshotPath)
			files, err := os.ReadDir(filepath.Dir(snap.GetSnapshotFilePath()))
			if err != nil {
				logger.Error(err)
			}

			snapFiles := ""
			for _, f := range files {
				snapFiles += f.Name() + ", "
			}

			logger.Error(snapFiles)

			files, _ = os.ReadDir(filepath.Dir(conf.ContainerSnapshotPath))
			if err != nil {
				logger.Error(err)
			}

			snapFiles = ""
			for _, f := range files {
				snapFiles += f.Name() + ", "
			}
			logger.Error(snapFiles)
		}
	}()

	<-loadDone

	loadSnapshotMetric.MetricMap[metrics.LoadVMM] = metrics.ToUS(time.Since(tStart))

	if loadErr != nil || activateErr != nil {
		multierr := multierror.Of(loadErr, activateErr)
		return nil, nil, multierr
	}

	vm.SnapBooted = true

	return &StartVMResponse{VMID: vmID, GuestIP: vm.GetIP()}, loadSnapshotMetric, nil
}
