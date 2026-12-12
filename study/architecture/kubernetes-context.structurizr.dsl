workspace "Kubernetes Current-State Architecture" "Evidence-backed logical context and container view for release-1.37-zh; runtime deployment is documented separately." {
  model {
    user = person "User / Automation" "Creates and observes workloads through kubectl, client-go, or direct HTTPS API calls."
    operator = person "Cluster Operator" "Bootstraps and operates the control plane and worker nodes."

    kubernetes = softwareSystem "Kubernetes" "API-centric control plane plus node agents; current-state source model." {
      tags "Current"
    }

    etcd = softwareSystem "etcd" "Strongly consistent API object store used by kube-apiserver." {
      tags "ExternalToSourceModel"
    }
    runtime = softwareSystem "Container Runtime" "CRI implementation such as containerd or CRI-O; concrete deployment is unknown." {
      tags "ExternalToSourceModel" "RuntimeUnknown"
    }
    csiDriver = softwareSystem "CSI Driver" "External storage driver invoked through CSI; concrete deployment is unknown." {
      tags "Optional" "RuntimeUnknown"
    }
    aggregatedAPI = softwareSystem "Aggregated API Server" "Optional extension API server registered through APIService." {
      tags "Optional"
    }
    cloudProvider = softwareSystem "Cloud Provider" "Optional cloud integration; provider and deployment are unknown." {
      tags "Optional" "RuntimeUnknown"
    }

    kubectl = container "kubectl" "Command-line client" "Go" "Builds REST requests through client-go and kubectl packages." {
      tags "Client"
    }
    apiServer = container "kube-apiserver" "API front door and delegation chain" "Go" "Authenticates, authorizes, admits, validates, serves discovery/watch, and stores API objects through registry storage." {
      tags "ControlPlane"
    }
    controllerManager = container "kube-controller-manager" "Core reconciliation loops" "Go" "Watches shared API state and reconciles desired state through the API server." {
      tags "ControlPlane"
    }
    scheduler = container "kube-scheduler" "Pod placement" "Go" "Watches Pods and Nodes, filters and scores candidates, then binds Pods through the API server." {
      tags "ControlPlane"
    }
    kubelet = container "kubelet" "Node agent" "Go" "Watches Pods assigned to its node and drives the CRI runtime and volume plugins." {
      tags "Node"
    }
    kubeProxy = container "kube-proxy" "Service data-plane programmer" "Go" "Watches Service and EndpointSlice state and programs node networking rules." {
      tags "Node"
    }

    user -> kubectl "uses"
    user -> apiServer "may call HTTPS API directly"
    operator -> kubernetes "bootstraps and operates"
    kubectl -> apiServer "HTTPS REST: create/read/watch"
    controllerManager -> apiServer "HTTPS REST: LIST/WATCH and writes"
    scheduler -> apiServer "HTTPS REST: LIST/WATCH and Pod binding"
    kubelet -> apiServer "HTTPS REST: Pod/status LIST/WATCH and writes"
    kubeProxy -> apiServer "HTTPS REST: Service/EndpointSlice LIST/WATCH"
    apiServer -> etcd "gRPC: read/write API objects"
    apiServer -> aggregatedAPI "HTTPS proxy: delegated API groups"
    kubelet -> runtime "CRI gRPC: sandbox/container lifecycle"
    kubelet -> csiDriver "CSI gRPC: volume operations"
    kubernetes -> cloudProvider "optional provider integration"
  }

  views {
    systemContext kubernetes "SystemContext" {
      include *
      autolayout lr
    }

    container kubernetes "ContainerView" {
      include *
      autolayout lr
    }

    styles {
      element "Person" {
        color #ffffff
        background #08427b
      }
      element "Software System" {
        color #ffffff
        background #1168bd
      }
      element "Container" {
        color #ffffff
        background #438dd5
      }
      element "ExternalToSourceModel" {
        color #ffffff
        background #6b7280
      }
      element "ControlPlane" {
        color #18181b
        background #bfdbfe
      }
      element "Node" {
        color #18181b
        background #bbf7d0
      }
      element "Client" {
        color #18181b
        background #fef3c7
      }
    }
  }
}

// Evidence:
// cmd/kube-apiserver/apiserver.go:31-34; cmd/kube-apiserver/app/server.go:146-202
// cmd/kube-controller-manager/controller-manager.go:31-34; cmd/kube-controller-manager/app/controllermanager.go:255-295
// cmd/kube-scheduler/scheduler.go:30-36; cmd/kube-scheduler/app/server.go:289-356
// cmd/kubelet/kubelet.go:34-40; pkg/kubelet/kubelet.go:396-423
// cmd/kube-proxy/proxy.go:29-32; cmd/kube-proxy/app/server.go:197-296,533-651
// pkg/controlplane/apiserver/config.go:199-208
// staging/README.md:3-5,42-50; go.work:7-42
