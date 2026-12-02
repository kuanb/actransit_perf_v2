resource "google_monitoring_notification_channel" "email" {
  display_name = "Personal email"
  type         = "email"

  labels = {
    email_address = var.alert_email
  }
}

# Spend cap. Catches accidental cost spikes (a runaway BQ query, a
# backfill stuck in a loop, an enabled-by-mistake API). Alerts at
# 50% / 90% / 100% of the monthly budget; default-IAM recipients
# disabled so the only notification path is our existing email channel
# (avoids dupes since the project owner == alert_email anyway). Requires
# billingbudgets.googleapis.com enabled on the project — one time:
#   gcloud services enable billingbudgets.googleapis.com --project=<id>
resource "google_billing_budget" "monthly_cap" {
  billing_account = var.billing_account_id
  display_name    = "actransit project monthly budget"

  budget_filter {
    projects = ["projects/${data.google_project.current.number}"]
  }

  # $10/mo cap. Steady-state usage runs ~$1.50–2/mo; the higher cap
  # gives headroom for occasional backfill-heavy weeks (~$0.30/day for
  # a few days during multi-day BQ writes + load jobs) without firing
  # the 50% threshold on routine maintenance.
  amount {
    specified_amount {
      currency_code = "USD"
      units         = "10"
    }
  }

  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.9 }
  threshold_rules { threshold_percent = 1.0 }

  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
    disable_default_iam_recipients   = true
  }
}

resource "google_monitoring_alert_policy" "scraper_5xx" {
  display_name = "actransit-scraper 5xx errors"
  combiner     = "OR"
  enabled      = false

  conditions {
    display_name = "Cloud Run 5xx rate > 0"

    condition_threshold {
      filter          = "resource.type = \"cloud_run_revision\" AND resource.labels.service_name = \"actransit-scraper\" AND metric.type = \"run.googleapis.com/request_count\" AND metric.labels.response_code_class = \"5xx\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_RATE"
      }
    }
  }

  alert_strategy {
    auto_close = "604800s"
  }

  # Keep the old alert active until its replacements and the dashboard are in place.
  depends_on = [google_monitoring_dashboard.scraper]
}

resource "google_logging_metric" "scrape_success" {
  name        = "actransit/scrape_success"
  description = "Successful vehicle scrape handler completions"
  filter      = <<-EOT
    resource.type="cloud_run_revision"
    resource.labels.service_name="actransit-scraper"
    jsonPayload.msg="scrape ok"
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_monitoring_alert_policy" "scrape_absent" {
  display_name = "actransit vehicle snapshot stale"
  combiner     = "OR"

  conditions {
    display_name = "No successful vehicle scrape for 10 minutes"

    condition_absent {
      filter   = "resource.type = \"cloud_run_revision\" AND metric.type = \"logging.googleapis.com/user/${google_logging_metric.scrape_success.name}\""
      duration = "600s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "No vehicle snapshot was successfully written in 10 minutes. Check the scraper logs and the vehicle request history on the dashboard."

    links {
      display_name = "Scraper dashboard"
      url          = local.scraper_dashboard_url
    }
  }

  notification_channels = [google_monitoring_notification_channel.email.id]
}

resource "google_logging_metric" "scrape_ridership_success" {
  name        = "actransit/scrape_ridership_success"
  description = "Successful scrape-ridership handler completions"
  filter      = <<-EOT
    resource.type="cloud_run_revision"
    resource.labels.service_name="actransit-scraper"
    jsonPayload.msg="scrape-ridership ok"
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_monitoring_alert_policy" "scrape_ridership_absent" {
  display_name = "actransit ridership snapshot stale"
  combiner     = "OR"

  conditions {
    display_name = "No successful ridership scrape for 10 minutes"

    condition_absent {
      filter   = "resource.type = \"cloud_run_revision\" AND metric.type = \"logging.googleapis.com/user/${google_logging_metric.scrape_ridership_success.name}\""
      duration = "600s"

      aggregations {
        alignment_period     = "60s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "No ridership snapshot was successfully written in 10 minutes. Check the scrape-ridership errors and the alert history on the dashboard."

    links {
      display_name = "Scraper dashboard"
      url          = local.scraper_dashboard_url
    }
  }

  notification_channels = [google_monitoring_notification_channel.email.id]

  alert_strategy {
    auto_close = "604800s"
  }
}

resource "google_monitoring_metric_descriptor" "published_kpi_last_publication" {
  type         = "custom.googleapis.com/actransit/published_kpi_last_publication"
  display_name = "Last published KPI snapshot"
  description  = "Unix time of the current published KPI snapshot generation. Zero means the object is missing."
  metric_kind  = "GAUGE"
  value_type   = "INT64"
  unit         = "s"
}

locals {
  published_kpi_last_publication = "last_over_time({\"${google_monitoring_metric_descriptor.published_kpi_last_publication.type}\", monitored_resource=\"global\", project_id=\"${var.project_id}\"}[45m])"
}

resource "google_monitoring_alert_policy" "published_kpi_stale" {
  display_name = "actransit published KPI snapshot stale"
  combiner     = "OR"

  conditions {
    display_name = "Published KPI snapshot missing or older than 48 hours"

    condition_prometheus_query_language {
      evaluation_interval = "300s"
      query               = "time() - ${local.published_kpi_last_publication} > 48 * 3600"
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The daily AC Transit KPI import has no published snapshot or its most recent successful publication is more than 48 hours old. Look for refresh-published-kpis errors on the dashboard."

    links {
      display_name = "Scraper dashboard"
      url          = local.scraper_dashboard_url
    }
  }

  notification_channels = [google_monitoring_notification_channel.email.id]
}
