package scraper

// Register Prometheus Service Discovery plugins for static, file, DNS, Docker
// (moby) and Kubernetes discovery.
import (
	_ "github.com/prometheus/prometheus/discovery/dns"
	_ "github.com/prometheus/prometheus/discovery/file"
	_ "github.com/prometheus/prometheus/discovery/kubernetes"
	_ "github.com/prometheus/prometheus/discovery/moby"
)
