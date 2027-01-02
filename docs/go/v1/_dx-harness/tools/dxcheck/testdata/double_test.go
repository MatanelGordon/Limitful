package examples

import "testing"

func TestFour(t *testing.T) {
	if four() != 4 {
		t.Error("double is not in the package")
	}
}
