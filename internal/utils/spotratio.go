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

import (
	"fmt"
	"strconv"
	"strings"
)

// ParsePercentage parses an integer percentage string between "0%" and "100%" (e.g. "80%").
func ParsePercentage(s string) (int, error) {
	if !strings.HasSuffix(s, "%") {
		return 0, fmt.Errorf("must end with %%")
	}
	v, err := strconv.Atoi(strings.TrimSuffix(s, "%"))
	if err != nil {
		return 0, err
	}
	if v < 0 || v > 100 {
		return 0, fmt.Errorf("must be between 0%% and 100%%")
	}
	return v, nil
}

// SpotRatioPercent parses a CapacityStrategy.SpotRatio value, treating an empty string as the default of 100%.
func SpotRatioPercent(spotRatio string) (int, error) {
	if spotRatio == "" {
		return 100, nil
	}
	v, err := ParsePercentage(spotRatio)
	if err != nil {
		return 0, fmt.Errorf("invalid spotRatio %q: %w", spotRatio, err)
	}
	return v, nil
}
