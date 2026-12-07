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
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"os"
	"path/filepath"
	"strings"
)

// ldbcTable is one CSV file of the LDBC SNB Interactive v1
// CsvComposite-LongDateFormatter layout: a header row, '|' as delimiter and
// datetimes as epoch milliseconds. Columns load by position, because some
// edge headers repeat a column name ("Person.id|Person.id|creationDate").
type ldbcTable struct {
	file  string // path under the dataset root
	table string
	ddl   string // columns in file order
}

// The tables the benchmark cases read. Names avoid MatrixOne keywords such as
// COMMENT, TYPE, LANGUAGE and URL.
var ldbcTables = []ldbcTable{
	{"dynamic/person_0_0.csv", "snb_person", "id bigint primary key, firstname varchar(128), lastname varchar(128), gender varchar(16), birthday bigint, creationdate bigint, locationip varchar(64), browserused varchar(64), langs varchar(1024), email text"},
	{"dynamic/person_knows_person_0_0.csv", "snb_knows", "person1id bigint, person2id bigint, creationdate bigint, primary key (person1id, person2id)"},
	{"dynamic/post_0_0.csv", "snb_post", "id bigint primary key, imagefile varchar(1024), creationdate bigint, locationip varchar(64), browserused varchar(64), langs varchar(1024), content text, msg_length int"},
	{"dynamic/comment_0_0.csv", "snb_comment", "id bigint primary key, creationdate bigint, locationip varchar(64), browserused varchar(64), content text, msg_length int"},
	{"dynamic/person_likes_post_0_0.csv", "snb_likes_post", "personid bigint, postid bigint, creationdate bigint, primary key (personid, postid)"},
	{"dynamic/person_likes_comment_0_0.csv", "snb_likes_comment", "personid bigint, commentid bigint, creationdate bigint, primary key (personid, commentid)"},
	{"dynamic/post_hasCreator_person_0_0.csv", "snb_post_creator", "postid bigint primary key, personid bigint"},
	{"dynamic/comment_hasCreator_person_0_0.csv", "snb_comment_creator", "commentid bigint primary key, personid bigint"},
	{"dynamic/comment_replyOf_post_0_0.csv", "snb_reply_post", "commentid bigint primary key, postid bigint"},
	{"dynamic/comment_replyOf_comment_0_0.csv", "snb_reply_comment", "commentid bigint primary key, parentid bigint"},
}

// The LDBC graph: Post and Comment share the message label and one ID space.
const ldbcGraph = `CREATE PROPERTY GRAPH snb
	VERTEX TABLES (
		snb_person AS person KEY (id) LABEL person PROPERTIES (id, firstname, lastname, birthday, creationdate, browserused),
		snb_post AS post KEY (id) LABEL post PROPERTIES (id, creationdate, browserused, msg_length)
			LABEL message PROPERTIES (id, creationdate, browserused, msg_length),
		snb_comment AS cmt KEY (id) LABEL cmt PROPERTIES (id, creationdate, browserused, msg_length)
			LABEL message PROPERTIES (id, creationdate, browserused, msg_length))
	EDGE TABLES (
		snb_knows AS knows KEY (person1id, person2id)
			SOURCE KEY (person1id) REFERENCES person (id) DESTINATION KEY (person2id) REFERENCES person (id)
			LABEL knows PROPERTIES (creationdate),
		snb_likes_post AS likes_post KEY (personid, postid)
			SOURCE KEY (personid) REFERENCES person (id) DESTINATION KEY (postid) REFERENCES post (id)
			LABEL likes PROPERTIES (creationdate),
		snb_likes_comment AS likes_cmt KEY (personid, commentid)
			SOURCE KEY (personid) REFERENCES person (id) DESTINATION KEY (commentid) REFERENCES cmt (id)
			LABEL likes PROPERTIES (creationdate),
		snb_post_creator AS post_creator KEY (postid)
			SOURCE KEY (postid) REFERENCES post (id) DESTINATION KEY (personid) REFERENCES person (id)
			LABEL has_creator NO PROPERTIES,
		snb_comment_creator AS cmt_creator KEY (commentid)
			SOURCE KEY (commentid) REFERENCES cmt (id) DESTINATION KEY (personid) REFERENCES person (id)
			LABEL has_creator NO PROPERTIES,
		snb_reply_post AS reply_post KEY (commentid)
			SOURCE KEY (commentid) REFERENCES cmt (id) DESTINATION KEY (postid) REFERENCES post (id)
			LABEL reply_of NO PROPERTIES,
		snb_reply_comment AS reply_cmt KEY (commentid)
			SOURCE KEY (commentid) REFERENCES cmt (id) DESTINATION KEY (parentid) REFERENCES cmt (id)
			LABEL reply_of NO PROPERTIES)`

// LDBCDataset loads an LDBC SNB Interactive v1 CsvComposite-LongDateFormatter
// dataset from dir, the directory that holds static/ and dynamic/.
func LDBCDataset(dir string) (Dataset, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return Dataset{}, err
	}
	ds := Dataset{Name: "ldbc-" + filepath.Base(root), Database: "graphbench_ldbc", Graphs: []string{ldbcGraph}}
	var missing []string
	for _, t := range ldbcTables {
		path := filepath.Join(root, t.file)
		if _, err := os.Stat(path); err != nil {
			missing = append(missing, t.file)
			continue
		}
		ds.Setup = append(ds.Setup,
			fmt.Sprintf("create table %s (%s)", t.table, t.ddl),
			fmt.Sprintf("load data infile '%s' into table %s fields terminated by '|' ignore 1 lines", path, t.table))
		ds.Tables = append(ds.Tables, t.table)
	}
	if len(missing) > 0 {
		return Dataset{}, moerr.NewInternalErrorNoCtxf("%s is not an LDBC SNB Interactive v1 CsvComposite dataset; missing %s",
			root, strings.Join(missing, ", "))
	}
	ds.Params = ldbcParams
	ds.Cases = ldbcCases()
	return ds, nil
}

// friendCounts is every person with at least one friend and that count;
// knows stores each pair once.
const friendCounts = `(select id, count(*) as n from (select person1id as id from snb_knows
	union all select person2id from snb_knows) k group by id) d`

// Case parameters, resolved in order after loading.
var ldbcParams = []Param{
	// The person with the most friends.
	{"hub", "select id from " + friendCounts + " order by n desc, id limit 1"},
	// A person with the median friend count.
	{"half", "select count(*) div 2 from " + friendCounts},
	{"typical", "select id from " + friendCounts + " order by n, id limit 1 offset {{half}}"},
	// The post with the most direct replies.
	{"post", "select postid from snb_reply_post group by postid order by count(*) desc, postid limit 1"},
}
