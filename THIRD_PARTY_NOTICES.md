# Third-party notices

obsd is Apache-2.0 (see [LICENSE](LICENSE)). It embeds the Go modules
below (direct and transitive), and the Docker image additionally ships
the DuckDB extension binaries (`ducklake`, `httpfs`) and Debian.

Regenerate with `go run github.com/google/go-licenses@v1.6.0 report
./cmd/obsd ./cmd/obsgen`.

| Module | License | Source |
|---|---|---|
| github.com/apache/arrow-go/v18 | Apache-2.0 | https://github.com/apache/arrow-go/blob/v18.5.1/LICENSE.txt |
| github.com/beorn7/perks/quantile | MIT | https://github.com/beorn7/perks/blob/v1.0.1/LICENSE |
| github.com/cespare/xxhash/v2 | MIT | https://github.com/cespare/xxhash/blob/v2.3.0/LICENSE.txt |
| github.com/dennwc/varint | MIT | https://github.com/dennwc/varint/blob/v1.0.0/LICENSE |
| github.com/duckdb/duckdb-go-bindings | MIT | https://github.com/duckdb/duckdb-go-bindings/blob/v0.20000.0/LICENSE |
| github.com/duckdb/duckdb-go/v2 | MIT | https://github.com/duckdb/duckdb-go/blob/v2.20000.0/LICENSE |
| github.com/dustin/go-humanize | MIT | https://github.com/dustin/go-humanize/blob/v1.0.1/LICENSE |
| github.com/edsrzf/mmap-go | BSD-3-Clause | https://github.com/edsrzf/mmap-go/blob/fad1cd13edbd/LICENSE |
| github.com/facette/natsort | BSD-3-Clause | https://github.com/facette/natsort/blob/2cd4dd1e2dcb/LICENSE |
| github.com/go-logfmt/logfmt | MIT | https://github.com/go-logfmt/logfmt/blob/v0.6.1/LICENSE |
| github.com/go-logr/logr | Apache-2.0 | https://github.com/go-logr/logr/blob/v1.4.4/LICENSE |
| github.com/go-logr/stdr | Apache-2.0 | https://github.com/go-logr/stdr/blob/v1.2.2/LICENSE |
| github.com/go-viper/mapstructure/v2 | MIT | https://github.com/go-viper/mapstructure/blob/v2.5.0/LICENSE |
| github.com/goccy/go-json | MIT | https://github.com/goccy/go-json/blob/v0.10.5/LICENSE |
| github.com/gogo/protobuf | BSD-3-Clause | https://github.com/gogo/protobuf/blob/v1.3.2/LICENSE |
| github.com/google/flatbuffers/go | Apache-2.0 | https://github.com/google/flatbuffers/blob/v25.12.19/LICENSE |
| github.com/google/uuid | BSD-3-Clause | https://github.com/google/uuid/blob/v1.6.0/LICENSE |
| github.com/grafana/loki/pkg/push | Apache-2.0 | https://github.com/grafana/loki/blob/f08fa0f5c48f/pkg/push/LICENSE |
| github.com/grafana/regexp | BSD-3-Clause | https://github.com/grafana/regexp/blob/f7b3be9d1853/LICENSE |
| github.com/hashicorp/go-version | MPL-2.0 | https://github.com/hashicorp/go-version/blob/v1.9.0/LICENSE |
| github.com/json-iterator/go | MIT | https://github.com/json-iterator/go/blob/v1.1.12/LICENSE |
| github.com/klauspost/compress/internal | Apache-2.0 | https://github.com/klauspost/compress/blob/v1.20.4/LICENSE |
| github.com/klauspost/compress/s2 | BSD-3-Clause | https://github.com/klauspost/compress/blob/v1.20.4/s2/LICENSE |
| github.com/klauspost/compress/snappy | BSD-3-Clause | https://github.com/klauspost/compress/blob/v1.20.4/snappy/LICENSE |
| github.com/klauspost/cpuid/v2 | MIT | https://github.com/klauspost/cpuid/blob/v2.4.0/LICENSE |
| github.com/klauspost/crc32 | BSD-3-Clause | https://github.com/klauspost/crc32/blob/v1.3.0/LICENSE |
| github.com/minio/crc64nvme | Apache-2.0 | https://github.com/minio/crc64nvme/blob/v1.1.1/LICENSE |
| github.com/minio/md5-simd | Apache-2.0 | https://github.com/minio/md5-simd/blob/v1.1.2/LICENSE |
| github.com/minio/minio-go/v7 | Apache-2.0 | https://github.com/minio/minio-go/blob/v7.4.1/LICENSE |
| github.com/modern-go/concurrent | Apache-2.0 | https://github.com/modern-go/concurrent/blob/bacd9c7ef1dd/LICENSE |
| github.com/modern-go/reflect2 | Apache-2.0 | https://github.com/modern-go/reflect2/blob/35a7c28c31ee/LICENSE |
| github.com/munnerz/goautoneg | BSD-3-Clause | https://github.com/munnerz/goautoneg/blob/a7dc8b61c822/LICENSE |
| github.com/philhofer/fwd | MIT | https://github.com/philhofer/fwd/blob/v1.2.0/LICENSE.md |
| github.com/prometheus/client_golang/prometheus | Apache-2.0 | https://github.com/prometheus/client_golang/blob/v1.25.0/LICENSE |
| github.com/prometheus/client_model/go | Apache-2.0 | https://github.com/prometheus/client_model/blob/v0.6.3/LICENSE |
| github.com/prometheus/common | Apache-2.0 | https://github.com/prometheus/common/blob/v0.72.1/LICENSE |
| github.com/prometheus/otlptranslator | Apache-2.0 | https://github.com/prometheus/otlptranslator/blob/v1.0.0/LICENSE |
| github.com/prometheus/procfs | Apache-2.0 | https://github.com/prometheus/procfs/blob/v0.22.0/LICENSE |
| github.com/prometheus/prometheus | Apache-2.0 | https://github.com/prometheus/prometheus/blob/v0.316.0/LICENSE |
| github.com/redis/go-redis/v9 | BSD-2-Clause | https://github.com/redis/go-redis/blob/v9.23.0/LICENSE |
| github.com/rs/xid | MIT | https://github.com/rs/xid/blob/v1.6.0/LICENSE |
| github.com/tinylib/msgp/msgp | MIT | https://github.com/tinylib/msgp/blob/v1.6.4/LICENSE |
| github.com/zeebo/xxh3 | BSD-2-Clause | https://github.com/zeebo/xxh3/blob/v1.1.0/LICENSE |
| go.duckdb.org/libduckdb/linux-amd64 | MIT | https://github.com/duckdb/duckdb/blob/main/LICENSE |
| go.opentelemetry.io/auto/sdk | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-go-instrumentation/blob/sdk/v1.2.1/sdk/LICENSE |
| go.opentelemetry.io/collector/featuregate | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-collector/blob/featuregate/v1.69.0/featuregate/LICENSE |
| go.opentelemetry.io/collector/pdata | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-collector/blob/pdata/v1.69.0/pdata/LICENSE |
| go.opentelemetry.io/otel | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-go/blob/v1.47.0/LICENSE |
| go.opentelemetry.io/otel/log | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-go/blob/log/v1.47.0/log/LICENSE |
| go.opentelemetry.io/otel/metric | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-go/blob/metric/v1.47.0/metric/LICENSE |
| go.opentelemetry.io/otel/trace | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-go/blob/trace/v1.47.0/trace/LICENSE |
| go.uber.org/atomic | MIT | https://github.com/uber-go/atomic/blob/v1.12.0/LICENSE.txt |
| go.uber.org/multierr | MIT | https://github.com/uber-go/multierr/blob/v1.11.0/LICENSE.txt |
| go.yaml.in/yaml/v3 | MIT | https://github.com/yaml/go-yaml/blob/v3.0.5/LICENSE |
| golang.org/x/crypto | BSD-3-Clause | https://cs.opensource.google/go/x/crypto/+/v0.58.0:LICENSE |
| golang.org/x/exp/constraints | BSD-3-Clause | https://cs.opensource.google/go/x/exp/+/f0251eb4:LICENSE |
| golang.org/x/net | BSD-3-Clause | https://cs.opensource.google/go/x/net/+/v0.62.0:LICENSE |
| golang.org/x/sync/errgroup | BSD-3-Clause | https://cs.opensource.google/go/x/sync/+/v0.24.0:LICENSE |
| golang.org/x/sys | BSD-3-Clause | https://cs.opensource.google/go/x/sys/+/v0.49.0:LICENSE |
| golang.org/x/text | BSD-3-Clause | https://cs.opensource.google/go/x/text/+/v0.43.0:LICENSE |
| golang.org/x/time/rate | BSD-3-Clause | https://cs.opensource.google/go/x/time/+/v0.16.0:LICENSE |
| golang.org/x/xerrors | BSD-3-Clause | https://cs.opensource.google/go/x/xerrors/+/7835f813:LICENSE |
| google.golang.org/genproto/googleapis/rpc/status | Apache-2.0 | https://github.com/googleapis/go-genproto/blob/2ffab32bce7e/googleapis/rpc/LICENSE |
| google.golang.org/grpc | Apache-2.0 | https://github.com/grpc/grpc-go/blob/v1.85.0/LICENSE |
| google.golang.org/protobuf | BSD-3-Clause | https://github.com/protocolbuffers/protobuf-go/blob/v1.36.12/LICENSE |
| gopkg.in/ini.v1 | Apache-2.0 | https://github.com/go-ini/ini/blob/v1.67.3/LICENSE |
| gopkg.in/yaml.v3 | MIT | https://github.com/go-yaml/yaml/blob/v3.0.1/LICENSE |
