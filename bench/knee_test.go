package bench

import "testing"

func TestKnee(t *testing.T) {
	for _, c := range []struct {
		name            string
		rates           []float64
		within          []bool
		knee, sustained float64
	}{
		{"never broken", []float64{50, 100, 200}, []bool{true, true, true}, 0, 200},
		{"broken twice", []float64{50, 100, 200, 300}, []bool{true, true, false, false}, 200, 100},
		{"one slow point is not the knee", []float64{50, 100, 200, 300}, []bool{false, true, true, true}, 0, 300},
		{"slow point, then broken", []float64{50, 100, 200, 300, 400}, []bool{true, false, true, false, false}, 300, 200},
		{"last rate alone", []float64{50, 100, 200}, []bool{true, true, false}, 200, 100},
		{"broken from the start", []float64{50, 100}, []bool{false, false}, 50, 0},
	} {
		var k Knee
		for i, r := range c.rates {
			if k.Broken() {
				t.Fatalf("%s: still measuring after the curve broke", c.name)
			}
			k.Add(r, c.within[i])
		}
		k.Finish()
		if k.Knee != c.knee || k.Sustained != c.sustained {
			t.Errorf("%s: knee %g sustained %g, want %g and %g", c.name, k.Knee, k.Sustained, c.knee, c.sustained)
		}
	}
}
