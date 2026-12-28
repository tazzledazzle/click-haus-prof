terraform {
  required_version = ">= 1.5"
  required_providers {
    kind = { source = "tehcyx/kind", version = "~> 0.9" }
    helm = { source = "hashicorp/helm", version = "~> 2.17" }
  }
}

variable "cluster_name" {
  type    = string
  default = "gbj"
}

variable "argocd_enabled" {
  type    = bool
  default = true
}

# Argo CD reads from GitHub, so enable this only after the code is pushed.
variable "root_app_enabled" {
  type    = bool
  default = false
}

resource "kind_cluster" "this" {
  name           = var.cluster_name
  wait_for_ready = true
  # A private kubeconfig, so your current kubectl context is left alone.
  kubeconfig_path = "${path.module}/kubeconfig"
}

provider "helm" {
  kubernetes {
    host                   = kind_cluster.this.endpoint
    cluster_ca_certificate = kind_cluster.this.cluster_ca_certificate
    client_certificate     = kind_cluster.this.client_certificate
    client_key             = kind_cluster.this.client_key
  }
}

# Terraform stops here: cluster, Argo CD and the root Application.
# Argo CD owns everything else.
resource "helm_release" "argocd" {
  count            = var.argocd_enabled ? 1 : 0
  name             = "argocd"
  namespace        = "argocd"
  create_namespace = true
  repository       = "https://argoproj.github.io/argo-helm"
  chart            = "argo-cd"
  version          = "10.20.14"

  # Without this health check, sync waves do not wait for child Applications.
  values = [yamlencode({
    configs = {
      cm = {
        "resource.customizations.health.argoproj.io_Application" = <<-LUA
          hs = {status = "Progressing", message = ""}
          if obj.status ~= nil and obj.status.health ~= nil then
            hs.status = obj.status.health.status
            hs.message = obj.status.health.message or ""
          end
          return hs
        LUA
      }
    }
    dex           = { enabled = false }
    notifications = { enabled = false }
  })]
}

resource "helm_release" "root_app" {
  count      = var.argocd_enabled && var.root_app_enabled ? 1 : 0
  name       = "gbj-root"
  namespace  = "argocd"
  repository = "https://argoproj.github.io/argo-helm"
  chart      = "argocd-apps"
  version    = "2.0.10"
  depends_on = [helm_release.argocd]

  values = [yamlencode({
    applications = {
      "gbj-root" = merge(
        yamldecode(file("${path.module}/../../../deploy/argocd/root-app.yaml")).spec,
        { namespace = "argocd" },
      )
    }
  })]
}

output "kubeconfig" {
  value = abspath(kind_cluster.this.kubeconfig_path)
}
