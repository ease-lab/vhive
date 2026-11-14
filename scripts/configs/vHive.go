// MIT License
//
// Copyright (c) 2023 Haoyuan Ma and vHive team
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

package configs

type VHiveConfigStruct struct {
	FirecrackerKernelImgDownloadUrl string
	StargzVersion                   string
	VHiveRepoPath                   string
	VHiveRepoBranch                 string
	VHiveRepoUrl                    string
	VHiveSetupConfigPath            string
	ForceRemote                     bool
	// K8sOnly sets up Kubernetes and its pod network alone: no Knative,
	// Istio, MetalLB, local registry or Knative CLI.
	K8sOnly bool
	// InitOnly stops create_multinode_cluster once kubeadm init has written
	// the join information, before it waits for workers and sets up the master
	// node, so it needs no answer on the terminal.
	InitOnly bool
	// ContainerdService makes setup_node install and start containerd as a
	// systemd service.
	ContainerdService bool
}

var VHive = VHiveConfigStruct{
	VHiveRepoPath:        ".",
	VHiveRepoBranch:      "main",
	VHiveRepoUrl:         "https://github.com/vhive-serverless/vHive.git",
	VHiveSetupConfigPath: "",
	ForceRemote:          false,
}
