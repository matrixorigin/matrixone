// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package graphbench

import (
	"os"
	"path/filepath"
	"strings"
)

// ldbcFixture is a tiny dataset in the LDBC SNB Interactive v1
// CsvComposite-LongDateFormatter layout, with the files' real headers. It
// lets the loader and the LDBC cases run without downloading a dataset.
// Person 1 has the most friends; post 100 has the most direct replies.
var ldbcFixture = map[string][]string{
	"dynamic/person_0_0.csv": {
		"id|firstName|lastName|gender|birthday|creationDate|locationIP|browserUsed|language|email",
		"1|Ann|Lee|female|628646400000|1266161530447|1.2.3.4|Firefox|en;zh|ann@a.org;ann@b.org",
		"2|Bo|Li|male|628646400000|1266161530447|1.2.3.5|Chrome|zh|bo@a.org",
		"3|Cy|Wu|male|628646400000|1266161530447|1.2.3.6|Safari|en|",
		"4|Di|Ng|female|628646400000|1266161530447|1.2.3.7|Chrome|en|di@a.org",
		"5|Ed|Ma|male|628646400000|1266161530447|1.2.3.8|Firefox|en|ed@a.org",
		"6|Fa|Ho|female|628646400000|1266161530447|1.2.3.9|Chrome|en|fa@a.org",
		"7|Gu|Yu|male|628646400000|1266161530447|1.2.3.10|Safari|en|gu@a.org",
		"6597069777240|Hu|Xu|female|628646400000|1266161530447|1.2.3.11|Chrome|en|hu@a.org",
	},
	// Each pair once, smaller id first, as in the real data.
	"dynamic/person_knows_person_0_0.csv": {
		"Person.id|Person.id|creationDate",
		"1|2|1266161530447", "1|3|1266161530447", "1|4|1266161530447", "1|5|1266161530447", "1|6|1266161530447",
		"2|3|1266161530447", "3|4|1266161530447", "4|7|1266161530447", "5|6597069777240|1266161530447",
	},
	"dynamic/post_0_0.csv": {
		"id|imageFile|creationDate|locationIP|browserUsed|language|content|length",
		"100||1266161530447|1.2.3.4|Chrome|en|About Gaddafi|13",
		"101|photo1.jpg|1266161530447|1.2.3.5|Firefox|||0",
		"102||1266161530447|1.2.3.6|Safari|zh|About Mao|9",
	},
	"dynamic/comment_0_0.csv": {
		"id|creationDate|locationIP|browserUsed|content|length",
		"200|1266161530447|1.2.3.4|Chrome|yes|3", "201|1266161530447|1.2.3.5|Firefox|no|2",
		"202|1266161530447|1.2.3.6|Safari|ok|2", "203|1266161530447|1.2.3.7|Chrome|thanks|6",
		"204|1266161530447|1.2.3.8|Chrome|right|5", "205|1266161530447|1.2.3.9|Firefox|maybe|5",
	},
	"dynamic/person_likes_post_0_0.csv": {
		"Person.id|Post.id|creationDate", "1|100|1266161530447", "1|101|1266161530447", "2|100|1266161530447", "3|102|1266161530447",
	},
	"dynamic/person_likes_comment_0_0.csv": {
		"Person.id|Comment.id|creationDate", "1|200|1266161530447", "1|203|1266161530447", "4|201|1266161530447",
	},
	"dynamic/post_hasCreator_person_0_0.csv":    {"Post.id|Person.id", "100|2", "101|3", "102|1"},
	"dynamic/comment_hasCreator_person_0_0.csv": {"Comment.id|Person.id", "200|1", "201|4", "202|5", "203|2", "204|3", "205|6597069777240"},
	"dynamic/comment_replyOf_post_0_0.csv":      {"Comment.id|Post.id", "200|100", "201|100", "202|101"},
	"dynamic/comment_replyOf_comment_0_0.csv":   {"Comment.id|Comment.id", "203|200", "204|200", "205|203"},
	// Files the loader ignores: a Hadoop checksum and a static entity.
	"dynamic/.person_0_0.csv.crc": {"crc"},
	"static/tag_0_0.csv":          {"id|name|url", "0|Gaddafi|http://dbpedia.org/resource/Gaddafi"},
}

// WriteLDBCFixture writes the fixture under dir.
func WriteLDBCFixture(dir string) error {
	for name, lines := range ldbcFixture {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}
