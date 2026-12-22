/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package utils

import "testing"

func TestParsePercentage(t *testing.T) {
	testCases := []struct {
		in      string
		want    int
		wantErr bool
	}{
		{in: "0%", want: 0},
		{in: "80%", want: 80},
		{in: "100%", want: 100},
		{in: "80", wantErr: true},
		{in: "101%", wantErr: true},
		{in: "-1%", wantErr: true},
		{in: "abc%", wantErr: true},
		{in: "", wantErr: true},
		{in: "+50%", wantErr: true},
		{in: "-0%", wantErr: true},
		{in: "05%", wantErr: true},
		{in: " 50%", wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := ParsePercentage(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParsePercentage(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
			}
			if err == nil && got != tc.want {
				t.Errorf("ParsePercentage(%q) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestSpotRatioPercent(t *testing.T) {
	if got, err := SpotRatioPercent(""); err != nil || got != 100 {
		t.Errorf(`SpotRatioPercent("") = %d, %v; want 100, nil`, got, err)
	}
	if got, err := SpotRatioPercent("25%"); err != nil || got != 25 {
		t.Errorf(`SpotRatioPercent("25%%") = %d, %v; want 25, nil`, got, err)
	}
	if _, err := SpotRatioPercent("abc"); err == nil {
		t.Errorf(`SpotRatioPercent("abc") expected an error`)
	}
}
