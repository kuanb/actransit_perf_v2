locals {
  # Keep the dashboard address stable since the dashboard also depends on the policies.
  scraper_dashboard_id  = "ee810a0e-ef1b-433e-923b-b9cceac8e4c4"
  scraper_dashboard_url = "https://console.cloud.google.com/monitoring/dashboards/custom/${local.scraper_dashboard_id}?project=${var.project_id}"
}

resource "google_monitoring_dashboard" "scraper" {
  dashboard_json = jsonencode({
    name        = "projects/${data.google_project.current.number}/dashboards/${local.scraper_dashboard_id}"
    displayName = "actransit-scraper"
    mosaicLayout = {
      columns = 12
      tiles = [
        {
          width  = 12
          height = 5
          widget = {
            title = "Scraper alerts"
            incidentList = {
              policyNames = [
                "alertPolicies/${basename(google_monitoring_alert_policy.scrape_absent.name)}",
                "alertPolicies/${basename(google_monitoring_alert_policy.scrape_ridership_absent.name)}",
                "alertPolicies/${basename(google_monitoring_alert_policy.published_kpi_stale.name)}",
              ]
            }
          }
        },
        {
          yPos   = 5
          width  = 6
          height = 5
          widget = {
            alertChart = { name = google_monitoring_alert_policy.scrape_absent.name }
          }
        },
        {
          xPos   = 6
          yPos   = 5
          width  = 6
          height = 5
          widget = {
            title = "Published KPI snapshot age"
            xyChart = {
              dataSets = [
                {
                  plotType = "LINE"
                  timeSeriesQuery = {
                    prometheusQuery = "(time() - (${local.published_kpi_last_publication} > 0)) / 3600"
                  }
                },
              ]
              thresholds = [{ value = 48, label = "48-hour alert threshold" }]
              yAxis      = { label = "hours", scale = "LINEAR" }
            }
          }
        },
        {
          yPos   = 10
          width  = 12
          height = 6
          widget = {
            title = "Scraper errors by request and handler"
            logsPanel = {
              filter = <<-EOT
                resource.type="cloud_run_revision"
                resource.labels.service_name="actransit-scraper"
                (httpRequest.status>=500 OR jsonPayload.level="ERROR" OR severity>=ERROR)
              EOT
            }
          }
        },
        {
          yPos   = 16
          width  = 6
          height = 4
          widget = {
            title = "Successful requests (last 1h)"
            scorecard = {
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"run.googleapis.com/request_count\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\" metric.labels.response_code_class=\"2xx\""
                  aggregation = {
                    alignmentPeriod    = "3600s"
                    perSeriesAligner   = "ALIGN_DELTA"
                    crossSeriesReducer = "REDUCE_SUM"
                  }
                }
              }
            }
          }
        },
        {
          xPos   = 6
          yPos   = 16
          width  = 6
          height = 4
          widget = {
            title = "5xx errors (last 1h)"
            scorecard = {
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"run.googleapis.com/request_count\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\" metric.labels.response_code_class=\"5xx\""
                  aggregation = {
                    alignmentPeriod    = "3600s"
                    perSeriesAligner   = "ALIGN_DELTA"
                    crossSeriesReducer = "REDUCE_SUM"
                  }
                }
              }
              thresholds = [
                { value = 1, color = "YELLOW", direction = "ABOVE" },
                { value = 5, color = "RED", direction = "ABOVE" },
              ]
            }
          }
        },
        {
          yPos   = 20
          width  = 12
          height = 6
          widget = {
            title = "Request count by response class"
            xyChart = {
              chartOptions = { mode = "COLOR" }
              dataSets = [
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "$${metric.labels.response_code_class}"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"run.googleapis.com/request_count\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\""
                      aggregation = {
                        alignmentPeriod    = "60s"
                        perSeriesAligner   = "ALIGN_RATE"
                        crossSeriesReducer = "REDUCE_SUM"
                        groupByFields      = ["metric.label.response_code_class"]
                      }
                    }
                  }
                },
              ]
              timeshiftDuration = "0s"
              yAxis = {
                label = "req/s"
                scale = "LINEAR"
              }
            }
          }
        },
        {
          yPos   = 26
          width  = 12
          height = 6
          widget = {
            title = "Request latency"
            xyChart = {
              chartOptions = { mode = "COLOR" }
              dataSets = [
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "p50"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"run.googleapis.com/request_latencies\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\""
                      aggregation = {
                        alignmentPeriod    = "60s"
                        perSeriesAligner   = "ALIGN_PERCENTILE_50"
                        crossSeriesReducer = "REDUCE_MEAN"
                      }
                    }
                  }
                },
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "p95"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"run.googleapis.com/request_latencies\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\""
                      aggregation = {
                        alignmentPeriod    = "60s"
                        perSeriesAligner   = "ALIGN_PERCENTILE_95"
                        crossSeriesReducer = "REDUCE_MEAN"
                      }
                    }
                  }
                },
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "p99"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"run.googleapis.com/request_latencies\" resource.type=\"cloud_run_revision\" resource.labels.service_name=\"actransit-scraper\""
                      aggregation = {
                        alignmentPeriod    = "60s"
                        perSeriesAligner   = "ALIGN_PERCENTILE_99"
                        crossSeriesReducer = "REDUCE_MEAN"
                      }
                    }
                  }
                },
              ]
              yAxis = {
                label = "ms"
                scale = "LINEAR"
              }
            }
          }
        },
        {
          yPos   = 32
          width  = 6
          height = 6
          widget = {
            title = "Vehicles in flight"
            xyChart = {
              chartOptions = { mode = "COLOR" }
              dataSets = [
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "in_flight"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"custom.googleapis.com/actransit/vehicles_in_flight\" resource.type=\"global\""
                      aggregation = {
                        alignmentPeriod  = "60s"
                        perSeriesAligner = "ALIGN_MEAN"
                      }
                    }
                  }
                },
              ]
              yAxis = {
                label = "vehicles"
                scale = "LINEAR"
              }
            }
          }
        },
        {
          xPos   = 6
          yPos   = 32
          width  = 6
          height = 6
          widget = {
            title = "Trips finalized per minute"
            xyChart = {
              chartOptions = { mode = "COLOR" }
              dataSets = [
                {
                  plotType       = "LINE"
                  targetAxis     = "Y1"
                  legendTemplate = "trips/min"
                  timeSeriesQuery = {
                    timeSeriesFilter = {
                      filter = "metric.type=\"custom.googleapis.com/actransit/trips_finalized_per_minute\" resource.type=\"global\""
                      aggregation = {
                        alignmentPeriod  = "60s"
                        perSeriesAligner = "ALIGN_MEAN"
                      }
                    }
                  }
                },
              ]
              yAxis = {
                label = "trips"
                scale = "LINEAR"
              }
            }
          }
        },
      ]
    }
  })
}
