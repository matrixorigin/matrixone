// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterservice

import (
	"regexp"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

// NewSelector return a default selector, this empty selector
// will select all instances. For CN type, it only select the
// ones whose work state is working.
func NewSelector() Selector {
	return Selector{}
}

// NewSelectAll will return all CN services.
func NewSelectAll() Selector {
	return Selector{
		all: true,
	}
}

// NewServiceIDSelector
func NewServiceIDSelector(serviceID string) Selector {
	return NewSelector().SelectByServiceID(serviceID)
}

// SelectByServiceID select service by service ID
func (s Selector) SelectByServiceID(serviceID string) Selector {
	s.byServiceID = true
	s.serviceID = serviceID
	return s
}

// SelectByLabel select service by label
func (s Selector) SelectByLabel(labels map[string]string, op Op) Selector {
	s.byLabel = true
	s.labelOp = op
	s.labels = labels
	return s
}

// SelectWithoutLabel updates the selector by removing the labels.
func (s Selector) SelectWithoutLabel(labels map[string]string) Selector {
	cloned := make(map[string]string, len(s.labels))
	for labelKey, labelValue := range s.labels {
		cloned[labelKey] = labelValue
	}
	s.labels = cloned
	for labelKey, labelValue := range s.labels {
		v, ok := labels[labelKey]
		if ok && v == labelValue {
			delete(s.labels, labelKey)
		}
	}
	return s
}

// LabelNum returns the number of labels in this selector.
func (s Selector) LabelNum() int {
	return len(s.labels)
}

func (s Selector) filterCN(cn metadata.CNService) bool {
	return s.filter(cn.ServiceID, cn.Labels)
}

func (s Selector) filterTN(tn metadata.TNService) bool {
	return s.filter(tn.ServiceID, tn.Labels)
}

func (s Selector) filter(serviceID string, labels map[string]metadata.LabelList) bool {
	if s.byServiceID {
		return serviceID == s.serviceID
	}
	return s.Match(labels)
}

// Match check if @labels match the selector.
// At most case, the selector's labels is subset of @labels
//
// return true, if @labels is empty.
func (s Selector) Match(labels map[string]metadata.LabelList) bool {
	if s.byLabel {
		switch s.labelOp {
		case Contain:
			if s.emptyLabel() && len(labels) > 0 {
				return false
			}
			// If it is an empty CN server, return true.
			if len(labels) == 0 {
				return true
			}
			return labelContains(s.labels, labels, nil)

		case EQ:
			if s.emptyLabel() && len(labels) > 0 {
				return false
			}
			// If it is an empty CN server, return true.
			if len(labels) == 0 {
				return true
			}
			return labelEQ(s.labels, labels)

		case EQ_Globbing:
			if s.emptyLabel() && len(labels) > 0 {
				return false
			}
			// If it is an empty CN server, return true.
			if len(labels) == 0 {
				return true
			}
			return labelEQGlobbing(s.labels, labels, s.regexpCache)

		default:
			return false
		}
	}
	return true
}

// MatchCN reports whether a CN satisfies every selector dimension, including
// service identity and labels.
func (s Selector) MatchCN(cn metadata.CNService) bool {
	return s.filterCN(cn)
}

// MatchCN reports whether a CN matches the selector while reusing glob
// patterns across repeated matches in the same snapshot.
func (m *SelectorMatcher) MatchCN(selector Selector, cn metadata.CNService) bool {
	return m.Bind(selector).filterCN(cn)
}

// Bind shares this matcher's compiled patterns with a selector for the same
// service snapshot. A previously bound selector keeps its cache.
func (m *SelectorMatcher) Bind(selector Selector) Selector {
	if m != nil && selector.labelOp == EQ_Globbing && selector.regexpCache == nil {
		m.once.Do(func() {
			m.regexpCache = newRegexCache(0)
		})
		selector.regexpCache = m.regexpCache
	}
	return selector
}

func (s Selector) emptyLabel() bool {
	return len(s.labels) == 0
}

// labelContains checks if the source labels contained by destination labels.
// The source labels are requested from client, and the destination labels are
// defined on CN servers. So this method is used to check if the request
// can be sent to this CN server.
func labelContains(
	src map[string]string, dst map[string]metadata.LabelList, comp func(string, string) bool,
) bool {
	for k, v := range src {
		values, ok := dst[k]
		if !ok {
			return false
		}
		if !containLabel(v, values.Labels, comp) {
			return false
		}
	}
	return true
}

func labelEQ(src map[string]string, dst map[string]metadata.LabelList) bool {
	l1 := len(src)
	l2 := len(dst)
	if l1 != l2 {
		return false
	}
	return labelContains(src, dst, nil)
}

func labelEQGlobbing(src map[string]string, dst map[string]metadata.LabelList, cache *regexpCache) bool {
	l1 := len(src)
	l2 := len(dst)
	if l1 != l2 {
		return false
	}
	return labelContains(src, dst, globbing(cache))
}

func containLabel(src string, dst []string, comp func(string, string) bool) bool {
	if comp == nil {
		comp = strings.EqualFold
	}
	for _, l := range dst {
		if comp(src, l) {
			return true
		}
	}
	return false
}

func globbing(cache *regexpCache) func(string, string) bool {
	return func(src, dst string) bool {
		if dst == "" {
			return false
		}
		// dst is '*', or starts with '*'.
		if strings.HasPrefix(dst, "*") {
			dst = "." + dst
		} else {
			for i := 1; i < len(dst); i++ {
				if dst[i] == '*' && dst[i-1] != '.' {
					dst = dst[:i] + "." + dst[i:]
				}
			}
		}
		if dst[0] != '^' {
			dst = "^" + dst
		}
		if dst[len(dst)-1] != '$' {
			dst = dst + "$"
		}
		if cache != nil {
			reg, err := cache.get(dst)
			if err != nil {
				return false
			}
			return reg.MatchString(src)
		}
		ok, err := regexp.MatchString(dst, src)
		if err != nil {
			return false
		}
		return ok
	}
}
