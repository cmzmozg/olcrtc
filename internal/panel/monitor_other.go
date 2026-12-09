//go:build !linux

package panel

// ai-generated: keep process monitoring available without Linux procfs.
type monitorCPU struct{}

// ai-generated: report unavailable host metrics on other operating systems.
func (*monitorCPU) host(_ string) hostMetrics {
	return hostMetrics{}
}
