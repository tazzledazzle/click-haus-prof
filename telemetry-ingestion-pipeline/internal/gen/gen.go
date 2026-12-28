// Package gen produces deterministic synthetic Bazel cache events.
package gen

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

const (
	tenants = 5
	repos   = 200
)

var mnemonics = []struct {
	name      string
	weight    float64
	hitRatio  float64
	latencyMS float64 // median
}{
	{"CppCompile", 0.45, 0.85, 40},
	{"Javac", 0.25, 0.80, 60},
	{"GoCompile", 0.20, 0.90, 25},
	{"TestRunner", 0.10, 0.60, 900},
}

// Generator is not safe for concurrent use.
type Generator struct {
	rng  *rand.Rand
	ids  *rand.ChaCha8
	zipf *rand.Zipf
}

func New(seed uint64) *Generator {
	var key [32]byte
	for i := range 8 {
		key[i] = byte(seed >> (8 * i))
	}
	rng := rand.New(rand.NewPCG(seed, seed))
	return &Generator{rng: rng, ids: rand.NewChaCha8(key), zipf: rand.NewZipf(rng, 1.2, 1, repos-1)}
}

// Invocation returns n events from one Bazel invocation.
func (g *Generator) Invocation(n int, now time.Time) []event.Event {
	id, err := uuid.NewRandomFromReader(g.ids)
	if err != nil {
		panic(err) // ChaCha8 reads cannot fail
	}
	repo := g.zipf.Uint64()
	shared := event.Event{
		Tenant: fmt.Sprintf("tenant-%d", repo%tenants), InvocationID: id.String(),
		Instance: "ci", Repo: fmt.Sprintf("repo-%03d", repo),
	}
	out := make([]event.Event, n)
	for i := range out {
		e := shared
		e.TS, e.RequestID = now.UTC(), uint64(i)+1
		m := mnemonics[0]
		for pick, j := g.rng.Float64(), 0; j < len(mnemonics); j++ {
			m = mnemonics[j]
			if pick -= m.weight; pick < 0 {
				break
			}
		}
		e.Mnemonic = m.name
		e.Method, e.Outcome = event.MethodGetActionResult, event.OutcomeHit
		if g.rng.Float64() >= m.hitRatio {
			e.Outcome = event.OutcomeMiss
		}
		e.BlobSize = uint64(math.Exp(g.rng.NormFloat64()*1.5 + 9))
		e.LatencyMS = uint32(m.latencyMS * math.Exp(g.rng.NormFloat64()))
		out[i] = e
	}
	return out
}

// Stage ramps linearly from From to To events per second over Duration.
type Stage struct {
	Duration time.Duration
	From, To float64
}

// Due is how many events an open-loop run should have sent after elapsed time.
// It depends only on time, so a slow receiver cannot slow the schedule.
func Due(stages []Stage, elapsed time.Duration) int {
	total := 0.0
	for _, s := range stages {
		t := min(elapsed, s.Duration)
		if t <= 0 {
			break
		}
		rateAtT := s.From + (s.To-s.From)*t.Seconds()/s.Duration.Seconds()
		total += (s.From + rateAtT) / 2 * t.Seconds()
		elapsed -= s.Duration
	}
	return int(total)
}
