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

package main

import (
	"flag"
	"fmt"
	"os"

	cloudlab "github.com/vhive-serverless/vHive/scripts/cloudlab"
	cluster "github.com/vhive-serverless/vHive/scripts/cluster"
	configs "github.com/vhive-serverless/vHive/scripts/configs"
	gpu "github.com/vhive-serverless/vHive/scripts/gpu"
	setup "github.com/vhive-serverless/vHive/scripts/setup"
	stargz "github.com/vhive-serverless/vHive/scripts/stargz"
	utils "github.com/vhive-serverless/vHive/scripts/utils"
)

func main() {
	var err error
	// Detect and prepare for the environment
	if err = utils.PrepareEnvironment(); err != nil {
		os.Exit(1)
	}
	defer utils.CleanEnvironment()

	// Set up arguments
	var help bool
	var useNFTables bool
	setupFlagsName := os.Args[0]
	setupFlags := flag.NewFlagSet(setupFlagsName, flag.ExitOnError)
	setupFlags.StringVar(&configs.VHive.VHiveSetupConfigPath, "setup-configs-dir", configs.VHive.VHiveSetupConfigPath, "Config directory for setting up vHive (left blank to use default configs in vHive repo)")
	setupFlags.StringVar(&configs.VHive.VHiveRepoPath, "vhive-repo-dir", configs.VHive.VHiveRepoPath, "vHive repo path (left blank to use online repo automatically)")
	setupFlags.StringVar(&configs.VHive.VHiveRepoBranch, "vhive-repo-branch", configs.VHive.VHiveRepoBranch, "vHive repo branch (valid only when using online repo)")
	setupFlags.StringVar(&configs.VHive.VHiveRepoUrl, "vhive-repo-url", configs.VHive.VHiveRepoUrl, "vHive repo url (valid only when using online repo)")
	setupFlags.BoolVar(&configs.VHive.ForceRemote, "force-remote", configs.VHive.ForceRemote, "Force scripts to use the online repo")
	setupFlags.BoolVar(&useNFTables, "nftables", false, "Use nftables for networking (default: iptables, use --nftables for nftables)")
	setupFlags.BoolVar(&configs.VHive.K8sOnly, "k8s-only", false, "Set up Kubernetes and its pod network only, without Knative, Istio, MetalLB, the local registry and the Knative CLI (stock-only)")
	setupFlags.BoolVar(&configs.VHive.InitOnly, "init-only", false, "create_multinode_cluster: stop after kubeadm init; join the workers, then run setup_master_node")
	setupFlags.BoolVar(&configs.VHive.ContainerdService, "containerd-service", false, "setup_node: install and start containerd as a systemd service")
	setupFlags.BoolVar(&help, "help", false, "Show help")
	setupFlags.BoolVar(&help, "h", false, "Show help")

	// Parse arguments
	setupFlags.Parse(os.Args[1:])
	// Show help
	if help {
		setupFlags.Usage()
		return
	}

	if setupFlags.NArg() < 1 {
		utils.FatalPrintf("Missing subcommand! Script terminated!\n")
		return
	}

	// Create logs
	if err = utils.CreateLogs(configs.System.CurrentDir, setupFlags.Args()[0]); err != nil {
		utils.CleanEnvironment()
		os.Exit(1)
	}

	// Current available commands
	subCmd := setupFlags.Args()[0]
	availableCmds := []string{
		"create_multinode_cluster",
		"create_one_node_cluster",
		"prepare_one_node_cluster",
		"setup_master_node",
		"setup_worker_kubelet",
		"setup_node",
		"start_onenode_vhive_cluster",
		"setup_nvidia_gpu",
		"setup_zipkin",
		"setup_system",
		"setup_gvisor_runtime",
		"setup_firecracker_containerd",
		"setup_stargz",
		"install_stock",
		"install_pmutools",
		"create_docker_image",
		"create_devmapper",
		"clean_fcctr",
	}

	// Check vHive repo
	// In-repo setup (default, use the current git repo as vHive repo)
	if configs.VHive.VHiveRepoPath == "." {
		repoRoot, err := utils.ExecShellCmd("git rev-parse --show-toplevel")
		if err != nil {
			// Invalid git repo, set vHive repo path to empty
			configs.VHive.VHiveRepoPath = ""
		} else {
			configs.VHive.VHiveRepoPath = repoRoot
		}
	}
	utils.CheckVHiveRepo()
	utils.InfoPrintf("vHive repo Path: %s\n", configs.VHive.VHiveRepoPath)

	// Check config directory
	if len(configs.VHive.VHiveSetupConfigPath) == 0 {
		configs.VHive.VHiveSetupConfigPath, err = utils.GetVHiveFilePath("configs/setup")
		if err != nil {
			utils.CleanEnvironment()
			os.Exit(1)
		}
	}

	// load config file
	utils.WaitPrintf("Loading config files from %s", configs.VHive.VHiveSetupConfigPath)
	if err = configs.VHive.LoadConfig(); !utils.CheckErrorWithMsg(err, "Failed to load config files!\n") {
		utils.CleanEnvironment()
		os.Exit(1)
	}
	if err = configs.System.LoadConfig(); !utils.CheckErrorWithMsg(err, "Failed to load config files!\n") {
		utils.CleanEnvironment()
		os.Exit(1)
	}
	if err = configs.Kube.LoadConfig(); !utils.CheckErrorWithMsg(err, "Failed to load config files!\n") {
		utils.CleanEnvironment()
		os.Exit(1)
	}
	if err = configs.Knative.LoadConfig(); !utils.CheckErrorWithMsg(err, "Failed to load config files!\n") {
		utils.CleanEnvironment()
		os.Exit(1)
	}
	utils.SuccessPrintf("\n")

	// The serverless stack is what the firecracker and gvisor modes are for.
	if configs.VHive.K8sOnly {
		switch subCmd {
		case "create_multinode_cluster", "create_one_node_cluster", "prepare_one_node_cluster", "setup_master_node", "setup_node":
			if setupFlags.NArg() >= 2 && setupFlags.Args()[1] != "stock-only" {
				utils.FatalPrintf("-k8s-only supports stock-only only, not %s!\n", setupFlags.Args()[1])
				utils.CleanEnvironment()
				os.Exit(1)
			}
		case "start_onenode_vhive_cluster":
			utils.FatalPrintf("-k8s-only cannot start a vHive cluster!\n")
			utils.CleanEnvironment()
			os.Exit(1)
		}
	}

	// Execute corresponding scripts
	switch subCmd {
	// Original scripts from `scripts/cluster` directory
	case "create_multinode_cluster":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <stock-containerd>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Create multinode cluster\n")
		err = cluster.CreateMultinodeCluster(setupFlags.Args()[1], useNFTables)
	case "create_one_node_cluster":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <stock-containerd>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Create one-node Cluster\n")
		err = cluster.CreateOneNodeCluster(setupFlags.Args()[1], useNFTables)
		if err == nil {
			utils.InfoPrintf("Set up master node\n")
			err = cluster.SetupMasterNode(setupFlags.Args()[1], useNFTables)
		}
	case "prepare_one_node_cluster":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <stock-containerd>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Create one-node Cluster\n")
		err = cluster.CreateOneNodeCluster(setupFlags.Args()[1], useNFTables)
	case "setup_master_node":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <stock-containerd>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Set up master node\n")
		err = cluster.SetupMasterNode(setupFlags.Args()[1], useNFTables)
	case "setup_worker_kubelet":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <stock-containerd>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Set up worker kubelet\n")
		err = cluster.SetupWorkerKubelet(setupFlags.Args()[1])
		// Original scripts from `scripts/cloudlab` directory
	case "setup_node":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <sandbox> [use-stargz]\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Set up node\n")
		if setupFlags.NArg() >= 3 {
			err = cloudlab.SetupNode(setupFlags.Args()[1], setupFlags.Args()[2])
		} else {
			err = cloudlab.SetupNode(setupFlags.Args()[1], "")
		}

	case "start_onenode_vhive_cluster":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <sandbox>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Start one-node vHive cluster\n")
		err = cloudlab.StartOnenodeVhiveCluster(setupFlags.Args()[1], useNFTables)
		// Original scripts from `scripts/cloudlab` directory
	case "setup_nvidia_gpu":
		utils.InfoPrintf("Set up Nvidia gpu\n")
		err = gpu.SetupNvidiaGpu()
		// Original scripts from `scripts` directory
	case "setup_zipkin":
		utils.InfoPrintf("Setup zipkin\n")
		err = setup.SetupZipkin()
	case "setup_system":
		utils.InfoPrintf("Set up system\n")
		err = setup.SetupSystem()
	case "setup_gvisor_runtime":
		utils.InfoPrintf("Set up gVisor runtime\n")
		err = setup.SetupGvisorRuntime()
	case "setup_firecracker_containerd":
		utils.InfoPrintf("Set up firecracker_containerd\n")
		err = setup.SetupFirecrackerContainerd()
	case "setup_stargz":
		if setupFlags.NArg() < 2 {
			utils.FatalPrintf("Missing parameters: %s <sandbox>\n", subCmd)
			utils.CleanEnvironment()
			os.Exit(1)
		}
		utils.InfoPrintf("Set up stargz\n")
		err = stargz.SetupStargz(setupFlags.Args()[1])
	case "install_stock":
		utils.InfoPrintf("Install stock\n")
		err = setup.InstallStock()
	case "install_pmutools":
		utils.InfoPrintf("Install pmutools\n")
		err = setup.InstallPmuTools()
	case "create_docker_image":
		utils.InfoPrintf("Create docker image\n")
		err = setup.CreateDockerImage()
	case "create_devmapper":
		utils.InfoPrintf("Create devmapper\n")
		err = setup.CreateDevmapper()
	case "clean_fcctr":
		utils.InfoPrintf("Clean fcctr\n")
		err = setup.CleanFcctr()
	default:
		utils.FatalPrintf("Invalid subcommand --> %s! Available subcommands list: \n", subCmd)
		for _, subCmd := range availableCmds {
			fmt.Printf("%s\n", subCmd)
		}
		utils.CleanEnvironment()
		os.Exit(1)
	}

	if err != nil {
		utils.FatalPrintf("Failed subcommand: %s!\n", subCmd)
		utils.CleanEnvironment()
		os.Exit(1)
	}
}
