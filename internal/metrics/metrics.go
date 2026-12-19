package metrics

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"
)

type Summary struct {
	Profile              string        `json:"profile"`
	Timestamp            string        `json:"timestamp"`
	CyclesStarted        int           `json:"cycles_started"`
	CyclesSuccess        int           `json:"cycles_success"`
	CyclesFailed         int           `json:"cycles_failed"`
	AllocationsCreated   int           `json:"allocations_created"`
	AllocationsDeleted   int           `json:"allocations_deleted"`
	CleanupUnconfirmed   int           `json:"cleanup_unconfirmed"`
	EchoSent             int           `json:"echo_sent"`
	EchoVerified         int           `json:"echo_verified"`
	EchoTimeout          int           `json:"echo_timeout"`
	EchoMismatch         int           `json:"echo_mismatch"`
	PayloadBytesSent     int64         `json:"payload_bytes_sent"`
	PayloadBytesVerified int64         `json:"payload_bytes_verified"`
	ObservationDuration  time.Duration `json:"duration"`
	GoodputBytesPerSec   float64       `json:"goodput_bytes_sec"`
	RttP50Ms             float64       `json:"rtt_p50_ms"`
	RttP95Ms             float64       `json:"rtt_p95_ms"`
	DatagramsOps         int64         `json:"datagrams_ops"`
	DatagramsCleanup     int64         `json:"datagrams_cleanup"`
	DatagramsTotal       int64         `json:"datagrams_total"`
}

func CalculatePercentiles(rtts []time.Duration) (p50, p95 float64) {
	if len(rtts) == 0 {
		return 0, 0
	}
	sorted := make([]float64, len(rtts))
	for i, r := range rtts {
		sorted[i] = float64(r.Microseconds()) / 1000.0
	}
	sort.Float64s(sorted)

	idx50 := int(float64(len(sorted))*0.50 + 0.5) - 1
	if idx50 < 0 {
		idx50 = 0
	}
	idx95 := int(float64(len(sorted))*0.95 + 0.5) - 1
	if idx95 < 0 {
		idx95 = 0
	}
	return sorted[idx50], sorted[idx95]
}

func SaveReport(pathJSON, pathCSV string, s Summary) error {
	fJSON, err := os.Create(pathJSON)
	if err != nil {
		return err
	}
	defer fJSON.Close()
	enc := json.NewEncoder(fJSON)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		return err
	}

	fCSV, err := os.Create(pathCSV)
	if err != nil {
		return err
	}
	defer fCSV.Close()
	w := csv.NewWriter(fCSV)
	defer w.Flush()

	_ = w.Write([]string{
		"profile", "cycles_success", "echo_sent", "echo_verified", "rtt_p50_ms", "rtt_p95_ms", "goodput_bytes_sec", "datagrams_total",
	})
	_ = w.Write([]string{
		s.Profile,
		fmt.Sprintf("%d", s.CyclesSuccess),
		fmt.Sprintf("%d", s.EchoSent),
		fmt.Sprintf("%d", s.EchoVerified),
		fmt.Sprintf("%.3f", s.RttP50Ms),
		fmt.Sprintf("%.3f", s.RttP95Ms),
		fmt.Sprintf("%.2f", s.GoodputBytesPerSec),
		fmt.Sprintf("%d", s.DatagramsTotal),
	})
	return nil
}
