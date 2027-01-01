data "aws_ssm_parameter" "trust_anchor_arn" {
  name = "/ahara/machines/trust-anchor-arn"
}

data "aws_ssm_parameter" "profile_arn" {
  name = "/ahara/machines/profile-arn"
}

data "aws_ssm_parameter" "entry_role_arn" {
  name = "/ahara/machines/entry-role-arn"
}

data "aws_ssm_parameter" "env_sensors_role_arn" {
  name = "/ahara/machines/workloads/house-sensors/environment-sensors/role-arn"
}

data "aws_ssm_parameter" "volt_role_arn" {
  name = "/ahara/machines/workloads/house-sensors/volt/role-arn"
}

data "aws_ssm_parameter" "volt_event_role_arn" {
  name = "/ahara/machines/workloads/house-sensors/volt-event/role-arn"
}

data "aws_ssm_parameter" "downsampling_role_arn" {
  name = "/ahara/machines/workloads/house-sensors/downsampling/role-arn"
}

data "aws_ssm_parameter" "raw_archive_role_arn" {
  name = "/ahara/machines/workloads/house-sensors/raw-archive/role-arn"
}

locals {
  enrollment_url = "https://trust.local.ahara.io:8443"
  influx_url     = "http://192.168.66.3:18086"
  collector_url  = "https://collector.local.ahara.io:8443"
  image_prefix   = "ghcr.io/chris-arsenault/house-sensors"

  otel_env = {
    DEPLOYMENT_ENVIRONMENT      = "nas-k3s"
    OTEL_EXPORTER_OTLP_ENDPOINT = "http://192.168.66.3:4318"
    OTEL_METRIC_EXPORT_INTERVAL = "30000"
    OTEL_METRICS_EXPORTER       = "otlp"
    OTEL_RESOURCE_ATTRIBUTES    = "service.namespace=house-sensors,deployment.environment=nas-k3s,project=house-sensors"
    OBS_INGEST_TOKEN_URL        = "https://auth.services.ahara.io/oauth2/token"
    OBS_INGEST_SCOPE            = "observability/ingest"
  }

  aws_env = {
    AWS_REGION          = "us-east-1"
    AWS_DEFAULT_REGION  = "us-east-1"
    AWS_SDK_LOAD_CONFIG = "1"
  }

  downsampling_ra_env = {
    AWS_RA_DOWNSAMPLING_WORKLOAD_ID         = "spiffe://ahara/house-sensors/downsampling"
    AWS_RA_DOWNSAMPLING_ENROLLMENT_URL      = local.enrollment_url
    AWS_RA_DOWNSAMPLING_TRUST_ANCHOR_ARN    = data.aws_ssm_parameter.trust_anchor_arn.value
    AWS_RA_DOWNSAMPLING_PROFILE_ARN         = data.aws_ssm_parameter.profile_arn.value
    AWS_RA_DOWNSAMPLING_ENTRY_ROLE_ARN      = data.aws_ssm_parameter.entry_role_arn.value
    AWS_RA_DOWNSAMPLING_ROLE_ARN            = data.aws_ssm_parameter.downsampling_role_arn.value
    AWS_RA_DOWNSAMPLING_SECRET_INFLUX_TOKEN = "/ahara/observability/influxdb-admin-token"
  }
}

resource "kubernetes_namespace_v1" "house_sensors" {
  metadata {
    name = "house-sensors"
    labels = {
      "app.kubernetes.io/managed-by" = "terraform"
      "app.kubernetes.io/part-of"    = "house-sensors"
    }
  }
}

# Shared single-node local-path PVC storing the three small JSON checkpoint
# files under separate subPaths (downsampling-medium, downsampling-long,
# raw-archive) so downsampling-long and raw-archive-cleanup can mount the
# upstream downsampling state dirs :ro.
resource "kubernetes_persistent_volume_claim_v1" "state" {
  wait_until_bound = false

  metadata {
    name      = "house-sensors-state"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
  }

  spec {
    access_modes       = ["ReadWriteOnce"]
    storage_class_name = "local-path"
    resources {
      requests = {
        storage = "1Gi"
      }
    }
  }
}

# ── Environment Sensors Collector ────────────────────────────────────────────

resource "kubernetes_deployment_v1" "environment_sensors" {
  metadata {
    name      = "environment-sensors"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "environment-sensors"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "environment-sensors"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "environment-sensors"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-standard"

        container {
          name              = "environment-sensors"
          image             = "${local.image_prefix}/collectors/environment-sensors:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_ENVIRONMENT_SENSORS",
            "--",
            "python",
            "-u",
            "env_sensor_collector.py",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          dynamic "env" {
            for_each = merge(local.otel_env, local.aws_env, {
              OTEL_SERVICE_NAME                                          = "house-sensors.environment-sensors"
              INFLUX_URL                                                 = local.influx_url
              INFLUX_ORG                                                 = "ahara"
              INFLUX_BUCKET                                              = "environment-data"
              COLLECTOR_URL                                              = local.collector_url
              AWS_RA_ENVIRONMENT_SENSORS_WORKLOAD_ID                     = "spiffe://ahara/house-sensors/environment-sensors"
              AWS_RA_ENVIRONMENT_SENSORS_ENROLLMENT_URL                  = local.enrollment_url
              AWS_RA_ENVIRONMENT_SENSORS_TRUST_ANCHOR_ARN                = data.aws_ssm_parameter.trust_anchor_arn.value
              AWS_RA_ENVIRONMENT_SENSORS_PROFILE_ARN                     = data.aws_ssm_parameter.profile_arn.value
              AWS_RA_ENVIRONMENT_SENSORS_ENTRY_ROLE_ARN                  = data.aws_ssm_parameter.entry_role_arn.value
              AWS_RA_ENVIRONMENT_SENSORS_ROLE_ARN                        = data.aws_ssm_parameter.env_sensors_role_arn.value
              AWS_RA_ENVIRONMENT_SENSORS_SECRET_INFLUX_TOKEN             = "/ahara/observability/influxdb-admin-token"
              AWS_RA_ENVIRONMENT_SENSORS_SECRET_COLLECTOR_TOKEN          = "/ahara/house-sensors/collector/api-token"
              AWS_RA_ENVIRONMENT_SENSORS_SECRET_OBS_INGEST_CLIENT_ID     = "/ahara/observability/ingest-client-id"
              AWS_RA_ENVIRONMENT_SENSORS_SECRET_OBS_INGEST_CLIENT_SECRET = "/ahara/observability/ingest-client-secret"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          resources {
            requests = {
              cpu    = "25m"
              memory = "64Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "256Mi"
            }
          }
        }
      }
    }
  }
}

# ── Voltage Collector ────────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "volt" {
  metadata {
    name      = "volt"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "volt"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "volt"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "volt"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-standard"

        container {
          name              = "volt"
          image             = "${local.image_prefix}/collectors/volt:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_VOLT",
            "--",
            "python",
            "-u",
            "voltage_collector.py",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          dynamic "env" {
            for_each = merge(local.otel_env, local.aws_env, {
              OTEL_SERVICE_NAME                           = "house-sensors.volt"
              INFLUXDB_URL                                = local.influx_url
              INFLUXDB_ORG                                = "ahara"
              INFLUXDB_BUCKET                             = "voltage-data"
              COLLECTOR_URL                               = local.collector_url
              AWS_RA_VOLT_WORKLOAD_ID                     = "spiffe://ahara/house-sensors/volt"
              AWS_RA_VOLT_ENROLLMENT_URL                  = local.enrollment_url
              AWS_RA_VOLT_TRUST_ANCHOR_ARN                = data.aws_ssm_parameter.trust_anchor_arn.value
              AWS_RA_VOLT_PROFILE_ARN                     = data.aws_ssm_parameter.profile_arn.value
              AWS_RA_VOLT_ENTRY_ROLE_ARN                  = data.aws_ssm_parameter.entry_role_arn.value
              AWS_RA_VOLT_ROLE_ARN                        = data.aws_ssm_parameter.volt_role_arn.value
              AWS_RA_VOLT_SECRET_INFLUXDB_TOKEN           = "/ahara/observability/influxdb-admin-token"
              AWS_RA_VOLT_SECRET_COLLECTOR_TOKEN          = "/ahara/house-sensors/collector/api-token"
              AWS_RA_VOLT_SECRET_OBS_INGEST_CLIENT_ID     = "/ahara/observability/ingest-client-id"
              AWS_RA_VOLT_SECRET_OBS_INGEST_CLIENT_SECRET = "/ahara/observability/ingest-client-secret"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          resources {
            requests = {
              cpu    = "25m"
              memory = "64Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "256Mi"
            }
          }
        }
      }
    }
  }
}

# ── Volt Event Web UI (:8085) ────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "volt_event" {
  metadata {
    name      = "volt-event"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "volt-event"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    # Single-node hostPort :8085 deployment: old pod must release :8085 first.
    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "volt-event"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "volt-event"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-standard"

        container {
          name              = "volt-event"
          image             = "${local.image_prefix}/management/volt-event:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_VOLT_EVENT",
            "--",
            "/docker-entrypoint.sh",
            "nginx",
            "-g",
            "daemon off;",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          port {
            name           = "http"
            container_port = 80
            host_port      = 8085
            protocol       = "TCP"
          }

          dynamic "env" {
            for_each = merge(local.aws_env, {
              INFLUX_URL                            = local.influx_url
              INFLUX_ORG                            = "ahara"
              INFLUX_BUCKET                         = "voltage-data"
              AWS_RA_VOLT_EVENT_WORKLOAD_ID         = "spiffe://ahara/house-sensors/volt-event"
              AWS_RA_VOLT_EVENT_ENROLLMENT_URL      = local.enrollment_url
              AWS_RA_VOLT_EVENT_TRUST_ANCHOR_ARN    = data.aws_ssm_parameter.trust_anchor_arn.value
              AWS_RA_VOLT_EVENT_PROFILE_ARN         = data.aws_ssm_parameter.profile_arn.value
              AWS_RA_VOLT_EVENT_ENTRY_ROLE_ARN      = data.aws_ssm_parameter.entry_role_arn.value
              AWS_RA_VOLT_EVENT_ROLE_ARN            = data.aws_ssm_parameter.volt_event_role_arn.value
              AWS_RA_VOLT_EVENT_SECRET_INFLUX_TOKEN = "/ahara/observability/influxdb-admin-token"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          readiness_probe {
            http_get {
              path = "/health"
              port = 80
            }
            initial_delay_seconds = 5
            period_seconds        = 10
            timeout_seconds       = 5
          }

          liveness_probe {
            http_get {
              path = "/health"
              port = 80
            }
            initial_delay_seconds = 20
            period_seconds        = 30
            timeout_seconds       = 5
          }

          resources {
            requests = {
              cpu    = "25m"
              memory = "32Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "128Mi"
            }
          }
        }
      }
    }
  }
}

# ── Downsampling (Medium) ────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "downsampling_medium" {
  metadata {
    name      = "downsampling-medium"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "downsampling-medium"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "downsampling-medium"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "downsampling-medium"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-batch"

        container {
          name              = "downsampling-medium"
          image             = "${local.image_prefix}/jobs/downsampling:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_DOWNSAMPLING",
            "--",
            "python",
            "-u",
            "raw_to_medium.py",
            "run-loop",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          dynamic "env" {
            for_each = merge(local.otel_env, local.aws_env, local.downsampling_ra_env, {
              OTEL_SERVICE_NAME                           = "house-sensors.downsampling-medium"
              INFLUX_URL                                  = local.influx_url
              INFLUX_ORG                                  = "ahara"
              DOWNSAMPLE_RAW_POWER_BUCKET                 = "voltage-data"
              DOWNSAMPLE_RAW_ENV_BUCKET                   = "environment-data"
              DOWNSAMPLE_MEDIUM_BUCKET                    = "sensors-medium"
              DOWNSAMPLE_MEDIUM_MEASUREMENT               = "sensors"
              DOWNSAMPLE_MEDIUM_STATE_FILE                = "/state/raw_to_medium_state.json"
              DOWNSAMPLE_MEDIUM_DAYS_BACK                 = "365"
              DOWNSAMPLE_MEDIUM_CHUNK_MINUTES             = "120"
              DOWNSAMPLE_MEDIUM_WRITE_BATCH_SIZE          = "10000"
              DOWNSAMPLE_MEDIUM_WRITE_BATCH_SLEEP_SECONDS = "0"
              DOWNSAMPLE_MEDIUM_CHUNK_SLEEP_SECONDS       = "0.1"
              DOWNSAMPLE_MEDIUM_INTERVAL_SECONDS          = "60"
              DOWNSAMPLE_MEDIUM_DELAY_SECONDS             = "60"
              DOWNSAMPLE_MEDIUM_OVERLAP_MINUTES           = "5"
              DOWNSAMPLE_MINUTE_THRESHOLD_QUANTILE        = "0.95"
              DOWNSAMPLE_MINUTE_THRESHOLD_ALPHA           = "0.2"
              DOWNSAMPLE_MINUTE_TARGET_ANOM_RATE          = "0.05"
              DOWNSAMPLE_MINUTE_RATE_BETA                 = "0.25"
              DOWNSAMPLE_MEDIUM_LEARN_THRESHOLDS          = "true"
              DOWNSAMPLE_MEDIUM_LEARN_INCREMENTAL         = "false"
              DOWNSAMPLE_ENSURE_MEDIUM_BUCKET             = "true"
              DOWNSAMPLE_MEDIUM_RETENTION_SECONDS         = "0"
              DOWNSAMPLE_ABS_BOUNDS_JSON                  = "{}"
              DOWNSAMPLE_MINUTE_THRESH_JSON               = "{}"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          volume_mount {
            name       = "state"
            mount_path = "/state"
            sub_path   = "downsampling-medium"
          }

          resources {
            requests = {
              cpu    = "50m"
              memory = "128Mi"
            }
            limits = {
              cpu    = "1000m"
              memory = "1Gi"
            }
          }
        }

        volume {
          name = "state"
          persistent_volume_claim {
            claim_name = kubernetes_persistent_volume_claim_v1.state.metadata[0].name
          }
        }
      }
    }
  }
}

# ── Downsampling (Long) ──────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "downsampling_long" {
  metadata {
    name      = "downsampling-long"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "downsampling-long"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "downsampling-long"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "downsampling-long"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-batch"

        container {
          name              = "downsampling-long"
          image             = "${local.image_prefix}/jobs/downsampling:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_DOWNSAMPLING",
            "--",
            "python",
            "-u",
            "medium_to_long_backfill.py",
            "run-loop",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          dynamic "env" {
            for_each = merge(local.otel_env, local.aws_env, local.downsampling_ra_env, {
              OTEL_SERVICE_NAME                    = "house-sensors.downsampling-long"
              INFLUX_URL                           = local.influx_url
              INFLUX_ORG                           = "ahara"
              DOWNSAMPLE_SRC_BUCKET                = "sensors-medium"
              DOWNSAMPLE_DST_BUCKET                = "sensors-long"
              DOWNSAMPLE_MEASUREMENT               = "sensors"
              DOWNSAMPLE_STATE_FILE                = "/state/medium_to_long_state.json"
              DOWNSAMPLE_MEDIUM_STATE_FILE         = "/downsampling-medium-state/raw_to_medium_state.json"
              DOWNSAMPLE_DAYS_BACK                 = "365"
              DOWNSAMPLE_CHUNK_MINUTES             = "360"
              DOWNSAMPLE_WRITE_BATCH_SIZE          = "10000"
              DOWNSAMPLE_WRITE_BATCH_SLEEP_SECONDS = "0"
              DOWNSAMPLE_CHUNK_SLEEP_SECONDS       = "0.1"
              DOWNSAMPLE_ADVANCE_EMPTY_WINDOWS     = "false"
              DOWNSAMPLE_INTERVAL_SECONDS          = "3600"
              DOWNSAMPLE_DELAY_MINUTES             = "10"
              DOWNSAMPLE_THRESHOLD_QUANTILE        = "0.95"
              DOWNSAMPLE_THRESHOLD_ALPHA           = "0.2"
              DOWNSAMPLE_TARGET_ANOM_RATE          = "0.05"
              DOWNSAMPLE_RATE_BETA                 = "0.25"
              DOWNSAMPLE_ENSURE_DST_BUCKET         = "true"
              DOWNSAMPLE_DST_RETENTION_SECONDS     = "0"
              DOWNSAMPLE_ABS_BOUNDS_JSON           = "{}"
              DOWNSAMPLE_HOUR_THRESH_JSON          = "{}"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          volume_mount {
            name       = "state"
            mount_path = "/state"
            sub_path   = "downsampling-long"
          }
          volume_mount {
            name       = "state"
            mount_path = "/downsampling-medium-state"
            sub_path   = "downsampling-medium"
            read_only  = true
          }

          resources {
            requests = {
              cpu    = "50m"
              memory = "128Mi"
            }
            limits = {
              cpu    = "1000m"
              memory = "1Gi"
            }
          }
        }

        volume {
          name = "state"
          persistent_volume_claim {
            claim_name = kubernetes_persistent_volume_claim_v1.state.metadata[0].name
          }
        }
      }
    }
  }
}

# ── Raw Archive Cleanup ──────────────────────────────────────────────────────

resource "kubernetes_deployment_v1" "raw_archive_cleanup" {
  metadata {
    name      = "raw-archive-cleanup"
    namespace = kubernetes_namespace_v1.house_sensors.metadata[0].name
    labels = {
      "app.kubernetes.io/name"    = "raw-archive-cleanup"
      "app.kubernetes.io/part-of" = "house-sensors"
    }
  }

  spec {
    replicas = 1

    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = {
        "app.kubernetes.io/name" = "raw-archive-cleanup"
      }
    }

    template {
      metadata {
        labels = {
          "app.kubernetes.io/name"    = "raw-archive-cleanup"
          "app.kubernetes.io/part-of" = "house-sensors"
        }
      }

      spec {
        priority_class_name = "apps-batch"

        container {
          name              = "raw-archive-cleanup"
          image             = "${local.image_prefix}/jobs/downsampling:${var.image_tag}"
          image_pull_policy = "Always"

          command = [
            "/usr/local/bin/truenas-roles-anywhere-bootstrap",
            "AWS_RA_RAW_ARCHIVE",
            "--",
            "python",
            "-u",
            "raw_archive_cleanup.py",
            "run-loop",
          ]

          security_context {
            allow_privilege_escalation = false
          }

          dynamic "env" {
            for_each = merge(local.otel_env, local.aws_env, {
              OTEL_SERVICE_NAME                               = "house-sensors.raw-archive-cleanup"
              INFLUX_URL                                      = local.influx_url
              INFLUX_ORG                                      = "ahara"
              AWS_RA_RAW_ARCHIVE_WORKLOAD_ID                  = "spiffe://ahara/house-sensors/raw-archive"
              AWS_RA_RAW_ARCHIVE_ENROLLMENT_URL               = local.enrollment_url
              AWS_RA_RAW_ARCHIVE_TRUST_ANCHOR_ARN             = data.aws_ssm_parameter.trust_anchor_arn.value
              AWS_RA_RAW_ARCHIVE_PROFILE_ARN                  = data.aws_ssm_parameter.profile_arn.value
              AWS_RA_RAW_ARCHIVE_ENTRY_ROLE_ARN               = data.aws_ssm_parameter.entry_role_arn.value
              AWS_RA_RAW_ARCHIVE_ROLE_ARN                     = data.aws_ssm_parameter.raw_archive_role_arn.value
              AWS_RA_RAW_ARCHIVE_SECRET_INFLUX_TOKEN          = "/ahara/observability/influxdb-admin-token"
              AWS_RA_RAW_ARCHIVE_SECRET_RAW_ARCHIVE_S3_BUCKET = "/ahara/house-sensors/raw-archive/s3-bucket"
              RAW_ARCHIVE_S3_PREFIX                           = "house-sensors/raw"
              RAW_ARCHIVE_RAW_BUCKETS                         = "environment-data,voltage-data"
              RAW_ARCHIVE_MEDIUM_BUCKET                       = "sensors-medium"
              RAW_ARCHIVE_LONG_BUCKET                         = "sensors-long"
              RAW_ARCHIVE_MEDIUM_MEASUREMENT                  = "sensors"
              RAW_ARCHIVE_STATE_FILE                          = "/state/raw_archive_cleanup_state.json"
              RAW_ARCHIVE_MEDIUM_STATE_FILE                   = "/downsampling-medium-state/raw_to_medium_state.json"
              RAW_ARCHIVE_LONG_STATE_FILE                     = "/downsampling-long-state/medium_to_long_state.json"
              RAW_ARCHIVE_RAW_RETENTION_DAYS                  = "30"
              RAW_ARCHIVE_MEDIUM_RETENTION_MONTHS             = "6"
              RAW_ARCHIVE_CHUNK_HOURS                         = "6"
              RAW_ARCHIVE_CHUNK_SLEEP_SECONDS                 = "2"
              RAW_ARCHIVE_INTERVAL_SECONDS                    = "3600"
              RAW_ARCHIVE_CREATE_S3_BUCKET                    = "false"
              RAW_ARCHIVE_DELETE_ENABLED                      = "false"
            })
            content {
              name  = env.key
              value = env.value
            }
          }

          volume_mount {
            name       = "state"
            mount_path = "/state"
            sub_path   = "raw-archive"
          }
          volume_mount {
            name       = "state"
            mount_path = "/downsampling-medium-state"
            sub_path   = "downsampling-medium"
            read_only  = true
          }
          volume_mount {
            name       = "state"
            mount_path = "/downsampling-long-state"
            sub_path   = "downsampling-long"
            read_only  = true
          }

          resources {
            requests = {
              cpu    = "50m"
              memory = "128Mi"
            }
            limits = {
              cpu    = "1000m"
              memory = "1Gi"
            }
          }
        }

        volume {
          name = "state"
          persistent_volume_claim {
            claim_name = kubernetes_persistent_volume_claim_v1.state.metadata[0].name
          }
        }
      }
    }
  }
}
