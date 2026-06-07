// Separate module for the real-cluster build so the simulator module stays
// dependency-free. It reuses the parent module's packages via a local replace.
//
// First build on a machine with module access:
//
//	cd realcluster
//	go mod tidy      # resolves client-go and transitive deps, writes go.sum
//	go build ./...
//
// The module path is a sub-path of the parent so it is allowed to import the
// parent's internal/ packages; `replace` points at the parent on disk.
module pipeline-watchdog/realcluster

go 1.22

require (
	pipeline-watchdog v0.0.0
	k8s.io/api v0.29.3
	k8s.io/apimachinery v0.29.3
	k8s.io/client-go v0.29.3
	k8s.io/metrics v0.29.3
)

replace pipeline-watchdog => ../
