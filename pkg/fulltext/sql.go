// Copyright 2022 Matrix Origin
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

package fulltext

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"vitess.io/vitess/go/mysql/collations/colldata"
)

/*
fulltext SQL generation

For natural language mode, it is a phrase search.  The search will be AND operation and with position as filter.

For boolean mode, the rule are the followings:
  - operation JOIN contains a list of + operators which is single TEXT or STAR values
  - operator + is considered as AND Operation.  + Operators can be a single TEXT/STAR or Group.  Operator + with children Group cannot be optimized to under JOIN.
  - operator - is not considered as AND operation because NOT filter is slow in SQL.
    Change the formula from A INTERSECT (NOT B) into A UNION (A INTERSECT B) and process the negative filter afterwards.
  - other operators are OR operation.

SQL generation from boolean search string is a Set theory.

e.g. search string +hello -world

the search string will convert into Pattern/Plan

((+ (TEXT hello)) (- (TEXT world)))

with set theory, we can formulae the above plans into

A\B = A - (A INTERSECT B)

Since NOT filter is slow in SQL, we change the plan into A UNION (A INTERSECT B) and process the negative later.

# The result SQL will be

A UNION ALL (A JOIN B)

In case there are multiple + operators like the search string "+A +B -(<C >D)"
JOIN will be used to optimize the SQL with Pattern/Plan

(((JOIN (+ (TEXT A)) (+ (TEXT B))) (- (GROUP (< (TEXT C)) (> (TEXT D)))))

# With plan above, we can formula the SQL like belows

(A INTERSECT B) UNION ((A INTERSECT B) INTERSECT C) UNION ((A INTERSECT B) INTERSECT D)

WITH t0 (A JOIN B)
(t0) UNION ALL (t0 JOIN C) UNION ALL (t0 JOIN D)

(A JOIN B) is the result contain both A and B. Consider it is the appearance of A and B (denoted as index 0 in SQL)).
(t0 JOIN C) is the result contain both A, B and C. Consider it is the appearance of A, B and C (denoted as index 1 in SQL).
(t0 JOIN D) is the result contain both A, B and D. Consider it is the appearance of A, B and D (denoted as index 2 in SQL).

For TD-IDF calculation,

Instead of caculating the TD-IDF from the words A, B, C and D,
we will calculate the score from word groups (A & B) -> "0" , (A & B & C) -> "1", (A & B & D) -> "2".
The ordering of the result remain the same and of course the score is different.

In case + operator with GROUP such as "+(A B) ~C -D",

Although operator + with GROUP cannot be optimized with JOIN Pattern node,  we can still optimize the SQL with JOIN like below

(+ (GROUP (TEXT A) (TEXT B))) (~ (TEXT C)) (- (TEXT D)))

# The generated SQL is like

A UNION B UNION (A INTERSECT C) UNION (A INTERSECT D) UNION (B INTERSECT C) UNION (B INTERSECT D)

(A) UNION ALL (B) UNION ALL (A JOIN C) UNION ALL (A JOIN D) UNION ALL (B JOIN C) UNION ALL (B JOIN D)

In case multiple + operator with single values and + operator with GROUP like "+A +B +(C D) E"

The plan like the followings:
((JOIN (+ (TEXT A)) (+ (TEXT B))) (+ (GROUP (TEXT C) (TEXT D))) (TEXT E))

To simplify the SQL, (+ (GROUP (TEXT C) (TEXT D))) will not considered as JOIN.

(A INTERSECT B) UNION (A INTERSECT B  INTERSECT C) UNION (A INTEREST B INTERSECT D) UNION (A INTERSECT B INTERSECT E)

WITH t0 (A JOIN B)
(t0) UNION ALL (t0 JOIN C) UNION ALL (t0 JOIN D) UNION ALL (t0 JOIN E)

IMPORTANT NOTE:
In SQL, please don't use ORDER BY, UNION to generate the SQL.  ORDER BY is slow and UNION will cause OOM.
*/
type SqlNode struct {
	Index    int32
	Label    string
	Sql      string
	IsJoin   bool
	Children []*SqlNode
}

func escape(src string) string {
	s := strings.ReplaceAll(src, `\`, `\\`)
	return strings.ReplaceAll(s, "'", `\'`)
}

func cappedTfExpr() string {
	return "CASE WHEN COUNT(*) > 255 THEN 255 ELSE COUNT(*) END"
}

func PhraseCountSQL(ps []*Pattern, mode int64, idxTable string) (string, bool, error) {
	if mode != int64(tree.FULLTEXT_NL) && mode != int64(tree.FULLTEXT_DEFAULT) {
		return "", false, nil
	}
	if len(ps) <= 1 {
		return "", false, nil
	}
	baseSQL, err := SqlPhrase(ps, mode, idxTable, false)
	if err != nil {
		return "", false, err
	}
	return fmt.Sprintf("SELECT COUNT(DISTINCT doc_id) FROM (%s) ft", baseSQL), true, nil
}

func PhraseTopKSQL(ps []*Pattern, mode int64, idxTable string, limit uint64) (string, bool, error) {
	if mode != int64(tree.FULLTEXT_NL) && mode != int64(tree.FULLTEXT_DEFAULT) {
		return "", false, nil
	}
	if len(ps) <= 1 {
		return "", false, nil
	}
	baseSQL, err := SqlPhrase(ps, mode, idxTable, false)
	if err != nil {
		return "", false, err
	}
	return fmt.Sprintf("SELECT doc_id, %s AS tf FROM (%s) ft GROUP BY doc_id ORDER BY tf DESC LIMIT %d", cappedTfExpr(), baseSQL, limit), true, nil
}

func PhraseTopKBM25SQL(ps []*Pattern, mode int64, idxTable string, idfSq float64, avgDocLen float64, nkeywords int, limit uint64) (string, bool, error) {
	if mode != int64(tree.FULLTEXT_NL) && mode != int64(tree.FULLTEXT_DEFAULT) {
		return "", false, nil
	}
	if len(ps) <= 1 {
		return "", false, nil
	}
	baseSQL, err := SqlPhrase(ps, mode, idxTable, false)
	if err != nil {
		return "", false, err
	}
	scoreExpr := fmt.Sprintf("%.17g * %.17g * (a.tf * (%.17g + 1) / (a.tf + %.17g * (1 - %.17g + %.17g * (CAST(COALESCE(dl.pos, 0) AS INT) / %.17g))))",
		float64(nkeywords), idfSq, BM25_K1, BM25_K1, BM25_B, BM25_B, avgDocLen)
	return fmt.Sprintf(
		"SELECT a.doc_id, %s AS score FROM (SELECT doc_id, %s AS tf FROM (%s) ft GROUP BY doc_id) a LEFT JOIN %s dl ON a.doc_id = dl.doc_id AND dl.word = '%s' ORDER BY score DESC LIMIT %d",
		scoreExpr, cappedTfExpr(), baseSQL, idxTable, DOC_LEN_WORD, limit,
	), true, nil
}

// SetLike0900 uses the index column declaration at lookup time, including indexes
// built before the planner carried 0900 collation information.
func SetLike0900(ps []*Pattern) {
	for _, p := range ps {
		p.like0900 = true
		SetLike0900(p.Children)
	}
}

// Escape user data before appending the optional prefix wildcard. All
// classic index paths use the same collation and SQL string escaping.
var escapeLikeToken = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")

func likeToken(column, text, suffix string) string {
	return fmt.Sprintf("%s COLLATE utf8mb4_0900_ai_ci LIKE '%s%s' ESCAPE '!'", column, escape(escapeLikeToken.Replace(text)), suffix)
}

func tokenPredicate(p *Pattern) string {
	if p.like0900 {
		return likeToken("word", p.Text, "")
	}
	return fmt.Sprintf("word = '%s'", escape(p.Text))
}

func prefixPredicate(p *Pattern, column string) string {
	prefix := strings.TrimSuffix(p.Text, "*")
	if p.like0900 {
		return likeToken(column, prefix, "%")
	}
	return fmt.Sprintf("prefix_eq(%s,'%s')", column, escape(prefix))
}

func booleanPrefixPredicate(p *Pattern, column, parser string) string {
	return prefixPredicate(p, column) + skipIgnoredPrefix(parser, column, strings.TrimSuffix(p.Text, "*"), p.like0900)
}

// The classic index also stores short tokens and stopwords. Apply the default
// Boolean parser's lookup policy here, leaving other parsers and phrase positions
// alone. A required term with no postings must still constrain its siblings.
var booleanStopwords = []string{
	"about", "are", "com", "for", "from", "how", "that", "the", "this", "und",
	"was", "what", "when", "where", "who", "will", "with", "www",
}

// Collation 255 is utf8mb4_0900_ai_ci, also used by the LIKE predicate.
var booleanLookup0900 = colldata.Lookup(255)

// Match possible stopwords using the lookup collation. Filter the stored
// token by spelling: MySQL indexes "thé" but skips "the", even though
// either spelling of the search term can match the accented posting.
func matchesBooleanStopword(stop, term string, prefix, like0900 bool) bool {
	if like0900 {
		return booleanLookup0900.Collate([]byte(stop), []byte(term), prefix) == 0
	}
	if prefix {
		return strings.HasPrefix(stop, term)
	}
	return stop == term
}

func defaultWordParser(parser string) bool { return parser == "" || parser == "default" }

// Count characters within a Latin token. Wider ngram runs (including CJK)
// have their own prefix semantics and must keep using the tokenizer.
func shortBooleanWord(word string) bool {
	n := 0
	for _, r := range word {
		n++
		if n >= 3 || !tokenizer.IsNgramLatin(r) || !unicode.Is(unicode.Latin, r) {
			return false
		}
	}
	return n > 0
}

// TEXT is a word. For english, it is fine to have a simple filter word = 'word".
// For Chinese, word should be tokenize into ngram
func GenTextSql(p *Pattern, mode int64, idxtbl string, parser string) (string, error) {

	if mode == int64(tree.FULLTEXT_BOOLEAN) && defaultWordParser(parser) {
		if shortBooleanWord(p.Text) {
			return fmt.Sprintf("SELECT doc_id FROM %s WHERE false", idxtbl), nil
		}
		for _, stop := range booleanStopwords {
			if !matchesBooleanStopword(stop, p.Text, false, p.like0900) {
				continue
			}
			if !p.like0900 {
				return fmt.Sprintf("SELECT doc_id FROM %s WHERE false", idxtbl), nil
			}
			return fmt.Sprintf("SELECT doc_id FROM %s WHERE %s AND word <> '%s' GROUP BY doc_id",
				idxtbl, tokenPredicate(p), stop), nil
		}
	}
	if parser == "json_value" {
		sql := fmt.Sprintf("SELECT doc_id FROM %s WHERE word = '%s'", idxtbl, escape(p.Text))
		return sql, nil
	}

	ps, err := ParsePatternInNLMode(p.Text, parser)
	if err != nil {
		return "", err
	}

	if p.like0900 {
		SetLike0900(ps)
	}
	sql, err := SqlPhrase(ps, mode, idxtbl, false)
	if err != nil {
		return "", err
	}

	return sql, nil
}

// Keep prefix_eq available to the index, then exclude ineligible matching
// tokens. For example, th* matches theatre but neither th, the nor that.
func skipIgnoredPrefix(parser, column, prefix string, like0900 bool) string {
	if !defaultWordParser(parser) || prefix == "" {
		return ""
	}
	var filter strings.Builder
	if shortBooleanWord(prefix) {
		fmt.Fprintf(&filter, " AND char_length(%s) >= 3", column)
	}
	for _, stop := range booleanStopwords {
		if matchesBooleanStopword(stop, prefix, true, like0900) {
			fmt.Fprintf(&filter, " AND %s <> '%s'", column, stop)
		}
	}
	return filter.String()
}

// PLUS node as JOIN.  Index is from TEXT/STAR node
// children of PLUS node can be a single TEXT/STAR or GROUP.
// In case of GROUP, mutiple SqlNodes will be generated.
func GenJoinPlusSql(p *Pattern, mode int64, idxtbl string, parser string) ([]*SqlNode, error) {

	var sql string
	var textps []*Pattern

	textps = findTextOrStarFromPattern(p, textps)
	sqlns := make([]*SqlNode, 0, len(textps))
	for _, tp := range textps {
		kw := tp.Text
		alias := fmt.Sprintf("t%d", tp.Index)
		sqlnode := &SqlNode{IsJoin: true, Index: tp.Index, Label: alias}
		if tp.Operator == TEXT {
			// TEXT
			textsql, err := GenTextSql(tp, mode, idxtbl, parser)
			if err != nil {
				return nil, err
			}
			sql = fmt.Sprintf("%s AS (%s)", alias, textsql)

			//sql = fmt.Sprintf("%s AS (SELECT doc_id FROM %s WHERE word = '%s')", alias, idxtbl, kw)
			sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: tp.Index, Label: alias, IsJoin: true, Sql: sql})

		} else {
			// STAR
			if kw[len(kw)-1] != '*' {
				return nil, moerr.NewInternalErrorNoCtx("wildcard search without character *")
			}
			sql = fmt.Sprintf("%s AS (SELECT doc_id FROM %s WHERE %s)", alias, idxtbl, booleanPrefixPredicate(tp, "word", parser))
			sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: tp.Index, Label: alias, IsJoin: true, Sql: sql})
		}

		sqlnode.Sql = fmt.Sprintf("SELECT %s.doc_id, CAST(%d as int) FROM %s", alias, sqlnode.Index, alias)
		sqlns = append(sqlns, sqlnode)
	}

	return sqlns, nil
}

// JOIN node.  Index is from JOIN node.  Index of TEXT/STAR is invalid
// Generate a JOIN subsql in children and union sql in Sql.
// subsql t0 is the table for all JOIN
func GenJoinSql(p *Pattern, mode int64, idxtbl string, parser string) ([]*SqlNode, error) {

	var sql string
	var textps []*Pattern
	tables := make([]string, 0)

	sqlnode := &SqlNode{IsJoin: true, Index: p.Index}
	idx := p.Index
	subidx := 0
	textps = findTextOrStarFromPattern(p, textps)

	for _, tp := range textps {
		kw := tp.Text
		alias := fmt.Sprintf("t%d%d", idx, subidx)
		tables = append(tables, alias)
		if tp.Operator == TEXT {
			textsql, err := GenTextSql(tp, mode, idxtbl, parser)
			if err != nil {
				return nil, err
			}
			sql = fmt.Sprintf("%s AS (%s)", alias, textsql)

			//sql = fmt.Sprintf("%s AS (SELECT doc_id FROM %s WHERE word = '%s')", alias, idxtbl, kw)
			sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: idx, Label: alias, IsJoin: true, Sql: sql})
			subidx++
		} else {
			if kw[len(kw)-1] != '*' {
				return nil, moerr.NewInternalErrorNoCtx("wildcard search without character *")
			}
			sql = fmt.Sprintf("%s AS (SELECT doc_id FROM %s WHERE %s)", alias, idxtbl, booleanPrefixPredicate(tp, "word", parser))
			sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: idx, Label: alias, IsJoin: true, Sql: sql})
			subidx++
		}
	}

	oncond := make([]string, 0, len(sqlnode.Children)-1)
	for i := range tables {
		if i > 0 {
			oncond = append(oncond, fmt.Sprintf("%s.doc_id = %s.doc_id", tables[0], tables[i]))
		}
	}

	label := fmt.Sprintf("t%d", p.Index)
	sql = fmt.Sprintf("%s AS (SELECT %s.doc_id FROM %s WHERE %s)", label, tables[0], strings.Join(tables, ", "),
		strings.Join(oncond, " AND "))
	sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: idx, Label: label, IsJoin: true, Sql: sql})

	sqlnode.Sql = fmt.Sprintf("SELECT %s.doc_id, CAST(%d as int) FROM %s", label, sqlnode.Index, label)
	sqlnode.Label = label

	return []*SqlNode{sqlnode}, nil
}

// generate the sql with the pattern.
// isJoin flag is true, geneate the SQL in JOIN mode (only for JOIN and PLUS node)
// if joinsql is not NILL, all the OR TEXT/STAR node will be joined with joinsql
func GenSql(p *Pattern, mode int64, idxtbl string, joinsql []*SqlNode, isJoin bool, parser string) ([]*SqlNode, error) {

	var sqls []*SqlNode
	var textps []*Pattern

	if isJoin {
		if p.Operator == JOIN {
			return GenJoinSql(p, mode, idxtbl, parser)
		} else {
			return GenJoinPlusSql(p, mode, idxtbl, parser)
		}
	}

	textps = findTextOrStarFromPattern(p, textps)

	if len(joinsql) == 0 {
		// NO JOIN

		for _, tp := range textps {
			var sql string
			idx := tp.Index
			kw := tp.Text
			alias := fmt.Sprintf("t%d", idx)
			sqlnode := &SqlNode{Index: idx, Label: alias, IsJoin: isJoin}
			if tp.Operator == TEXT {
				textsql, err := GenTextSql(tp, mode, idxtbl, parser)
				if err != nil {
					return nil, err
				}
				subsql := fmt.Sprintf("%s AS (%s)", alias, textsql)
				sql = fmt.Sprintf("SELECT doc_id, CAST(%d as int) FROM %s", idx, alias)
				sqlnode.Sql = sql
				sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: idx, Label: alias, IsJoin: isJoin, Sql: subsql})

			} else {
				if kw[len(kw)-1] != '*' {
					return nil, moerr.NewInternalErrorNoCtx("wildcard search without character *")
				}
				sql = fmt.Sprintf("SELECT doc_id, CAST(%d as int) FROM %s WHERE %s", idx, idxtbl, booleanPrefixPredicate(tp, "word", parser))
				sqlnode.Sql = sql

			}
			sqls = append(sqls, sqlnode)
		}

	} else {

		for _, jn := range joinsql {
			for _, tp := range textps {
				var sql string
				idx := tp.Index
				kw := tp.Text
				alias := fmt.Sprintf("t%d", idx)
				sqlnode := &SqlNode{Index: idx, Label: alias, IsJoin: isJoin}
				if tp.Operator == TEXT {
					textsql, err := GenTextSql(tp, mode, idxtbl, parser)
					if err != nil {
						return nil, err
					}
					subsql := fmt.Sprintf("%s AS (%s)", alias, textsql)
					sql = fmt.Sprintf("SELECT %s.doc_id, CAST(%d as int) FROM %s, %s WHERE %s.doc_id = %s.doc_id",
						jn.Label, idx, alias, jn.Label, jn.Label, alias)
					sqlnode.Sql = sql
					sqlnode.Children = append(sqlnode.Children, &SqlNode{Index: idx, Label: alias, IsJoin: isJoin, Sql: subsql})

				} else {
					if kw[len(kw)-1] != '*' {
						return nil, moerr.NewInternalErrorNoCtx("wildcard search without character *")
					}
					predicate := booleanPrefixPredicate(tp, alias+".word", parser)
					if !tp.like0900 {
						prefix := kw[:len(kw)-1]
						predicate = fmt.Sprintf("prefix_eq(%s.word, '%s')%s", alias, escape(prefix), skipIgnoredPrefix(parser, alias+".word", prefix, false))
					}
					sql = fmt.Sprintf("SELECT %s.doc_id, CAST(%d as int) FROM %s as %s, %s WHERE %s.doc_id = %s.doc_id AND %s",
						jn.Label, idx, idxtbl, alias, jn.Label, jn.Label, alias, predicate)
					sqlnode.Sql = sql

				}
				sqls = append(sqls, sqlnode)
			}

		}
	}

	return sqls, nil
}

// Generate SQL in boolean mode
func SqlBoolean(ps []*Pattern, mode int64, idxtbl string, parser string) (string, error) {

	var err error
	var join []*SqlNode
	var sqls []*SqlNode
	// check JOIN

	if len(ps) == 1 {
		if ps[0].Operator == JOIN {
			join, err = GenSql(ps[0], mode, idxtbl, nil, true, parser)
			if err != nil {
				return "", err
			}
			sqls = append(sqls, join...)
		} else {
			s, err := GenSql(ps[0], mode, idxtbl, nil, false, parser)
			if err != nil {
				return "", err
			}
			sqls = append(sqls, s...)
		}
	} else {
		startidx := 0
		if ps[0].Operator == JOIN {
			join, err = GenSql(ps[0], mode, idxtbl, nil, true, parser)
			if err != nil {
				return "", err
			}
			sqls = append(sqls, join...)
			startidx++
		} else if ps[0].Operator == PLUS {
			// Plus with Group also make as JOIN
			join, err = GenSql(ps[0], mode, idxtbl, nil, true, parser)
			if err != nil {
				return "", err
			}
			sqls = append(sqls, join...)
			startidx++
		}

		for i := startidx; i < len(ps); i++ {
			p := ps[i]
			s, err := GenSql(p, mode, idxtbl, join, false, parser)
			if err != nil {
				return "", err
			}
			sqls = append(sqls, s...)
		}
	}

	// generate final sql

	subsql := make([]string, 0)
	union := make([]string, 0)
	duplicate := make(map[string]bool)

	for _, s := range sqls {
		union = append(union, s.Sql)
		for _, c := range s.Children {
			_, ok := duplicate[c.Label]
			if !ok {
				subsql = append(subsql, c.Sql)
				duplicate[c.Label] = true
			}
		}
	}

	ret := ""
	if len(subsql) > 0 {
		ret = "WITH "
		ret += strings.Join(subsql, ", ")
		ret += " "
	}
	ret += strings.Join(union, " UNION ALL ")

	return ret, nil
}

// Generate SQL in phrase mode.  It is the same for natural language mode and phrase search in boolean mode
func SqlPhrase(ps []*Pattern, mode int64, idxtbl string, withIndex bool) (string, error) {

	var sql string
	var union []string

	// get plain text
	if len(ps) == 1 {
		tp := ps[0]
		kw := tp.Text

		if tp.Operator == TEXT {
			if withIndex {
				sql = fmt.Sprintf("SELECT doc_id, CAST(%d as int) FROM %s WHERE %s",
					tp.Index, idxtbl, tokenPredicate(tp))
			} else {
				sql = fmt.Sprintf("SELECT doc_id FROM %s WHERE %s",
					idxtbl, tokenPredicate(tp))

			}
		} else {
			if kw[len(kw)-1] != '*' {
				return "", moerr.NewInternalErrorNoCtx("wildcard search without character *")
			}
			if withIndex {
				sql = fmt.Sprintf("SELECT doc_id, CAST(%d as int) FROM %s WHERE %s",
					tp.Index, idxtbl, prefixPredicate(tp, "word"))
			} else {
				sql = fmt.Sprintf("SELECT doc_id FROM %s WHERE %s",
					idxtbl, prefixPredicate(tp, "word"))

			}

		}

		if mode == int64(tree.FULLTEXT_BOOLEAN) {
			// in boolean mode, we ignore the word occurrence.  GROUP BY will remove the duplicate doc_id and
			// hence avoid a huge number of records produced after JOIN.
			sql += " GROUP BY doc_id"
		}
	} else {

		// Phrase match without an N-way self-join.  A phrase occurrence is a set
		// of positions where every word i sits at pos = anchor + offset_i for one
		// common anchor (offset_i is the word's distance from the first word).
		// Normalize each word's hit to its anchor (anchor = pos - offset_i),
		// UNION ALL the per-word hits, then group by (doc_id, anchor): a group
		// holding all len(ps) words is one phrase occurrence.  This is linear in
		// the per-word posting lists instead of the combinatorial blow-up of
		// joining all len(ps) words pairwise on doc_id + pos.  Including anchor in
		// the group key keeps it correct when a word repeats in a document: each
		// occurrence falls into a distinct anchor bucket and every slot
		// contributes at most one row per anchor, so COUNT(*) = len(ps) holds.
		base := ps[0].Position
		for _, tp := range ps {
			var cond string
			kw := tp.Text
			if tp.Operator == TEXT {
				cond = tokenPredicate(tp)
			} else {
				if kw[len(kw)-1] != '*' {
					return "", moerr.NewInternalErrorNoCtx("wildcard search without character *")
				}
				cond = prefixPredicate(tp, "word")
			}
			union = append(union, fmt.Sprintf("SELECT doc_id, pos - %d AS anchor FROM %s WHERE %s",
				tp.Position-base, idxtbl, cond))
		}

		innerUnion := strings.Join(union, " UNION ALL ")
		proj := "doc_id"
		if withIndex {
			proj = "doc_id, CAST(0 as int)"
		}

		if mode == int64(tree.FULLTEXT_BOOLEAN) {
			// in boolean mode we ignore the occurrence count: collapse to one
			// row per doc_id, the same dedup the old GROUP BY kw0.doc_id did.
			sql = fmt.Sprintf("SELECT %s FROM (SELECT doc_id FROM (%s) anchors GROUP BY doc_id, anchor HAVING COUNT(*) = %d) phrase GROUP BY doc_id",
				proj, innerUnion, len(ps))
		} else {
			// NL mode keeps one row per phrase occurrence so tf is preserved.
			sql = fmt.Sprintf("SELECT %s FROM (%s) anchors GROUP BY doc_id, anchor HAVING COUNT(*) = %d",
				proj, innerUnion, len(ps))
		}
	}

	//logutil.Infof("SQL is %s", sql)

	return sql, nil
}

// API for generate SQL from pattern
func PatternToSql(ps []*Pattern, mode int64, idxTable string, parser string, algo FullTextScoreAlgo) (string, error) {
	if len(ps) == 0 {
		return "", moerr.NewInvalidInputNoCtx("fulltext search pattern must not be empty")
	}
	sql, err := patternToSql(ps, mode, idxTable, parser)
	if err != nil {
		return "", err
	}
	switch algo {
	case ALGO_BM25:
		newSql := genBM25SQL(sql, idxTable)
		return newSql, nil
	case ALGO_TFIDF:
	default:
		return "", moerr.NewInternalErrorNoCtx("invalid fulltext search mode")
	}
	return sql, nil
}

func genBM25SQL(sql string, idxTable string) string {
	return fmt.Sprintf("select a.*, CAST(COALESCE(dl.pos, 0) AS INT) as doc_len from (%s) a LEFT JOIN %s dl ON a.doc_id = dl.doc_id AND dl.word = '%s'", sql, idxTable, DOC_LEN_WORD)
}

func patternToSql(ps []*Pattern, mode int64, idxtbl string, parser string) (string, error) {
	switch mode {
	case int64(tree.FULLTEXT_NL), int64(tree.FULLTEXT_DEFAULT):
		return SqlPhrase(ps, mode, idxtbl, true)
	case int64(tree.FULLTEXT_BOOLEAN):
		if ps[0].Operator == PHRASE {
			return SqlPhrase(ps[0].Children, mode, idxtbl, true)
		} else {
			return SqlBoolean(ps, mode, idxtbl, parser)
		}
	case int64(tree.FULLTEXT_QUERY_EXPANSION), int64(tree.FULLTEXT_NL_QUERY_EXPANSION):
		return "", moerr.NewInternalErrorNoCtx("Query Expansion mode not supported")
	default:
		return "", moerr.NewInternalErrorNoCtx("invalid fulltext search mode")
	}
}
