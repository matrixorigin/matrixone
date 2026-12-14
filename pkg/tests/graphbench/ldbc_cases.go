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
	"strings"
)

// knowsPattern is a chain of undirected friendships from p0.
func knowsPattern(hops int, start string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "(p0 is person where p0.id = {{%s}})", start)
	for i := 1; i <= hops; i++ {
		fmt.Fprintf(&b, "-[is knows]-(p%d is person)", i)
	}
	return b.String()
}

// knowsBranches spells the chain as joins, one UNION ALL branch per
// orientation of every hop. knows has no self-loops, so the reverse
// orientation needs no self-loop filter.
func knowsBranches(hops int, start, sel string) string {
	var branches []string
	for mask := 0; mask < 1<<hops; mask++ {
		var b strings.Builder
		fmt.Fprintf(&b, "select %s from snb_person p0", sel)
		for i := 1; i <= hops; i++ {
			from, to := "person1id", "person2id"
			if mask&(1<<(i-1)) != 0 {
				from, to = to, from
			}
			fmt.Fprintf(&b, " join snb_knows k%d on k%d.%s = p%d.id join snb_person p%d on p%d.id = k%d.%s",
				i, i, from, i-1, i, i, i, to)
		}
		fmt.Fprintf(&b, " where p0.id = {{%s}}", start)
		branches = append(branches, b.String())
	}
	return unionAll(branches...)
}

func ldbcCases() []Case {
	friends := func(name, row, start string) Case {
		return newCase(name, row,
			"select id from graph_table(snb match "+knowsPattern(1, start)+" columns (p1.id as id)) g",
			knowsBranches(1, start, "p1.id"),
			// Without the endpoint joins that the graph definition implies.
			unionAll(
				fmt.Sprintf("select person2id from snb_knows where person1id = {{%s}}", start),
				fmt.Sprintf("select person1id from snb_knows where person2id = {{%s}}", start)))
	}
	chain := func(name, row, start string, hops int) Case {
		last := fmt.Sprintf("p%d", hops)
		return newCase(name, row,
			fmt.Sprintf("select count(*), sum(id) from graph_table(snb match %s columns (%s.id as id)) g", knowsPattern(hops, start), last),
			fmt.Sprintf("select count(*), sum(id) from (%s) u", knowsBranches(hops, start, last+".id as id")))
	}
	cases := make([]Case, 0, 9)
	cases = append(cases,
		friends("ldbc_friends_typical", rowSelective, "typical"),
		friends("ldbc_friends_hub", rowSkew, "hub"),
		chain("ldbc_fof_typical", rowChains, "typical", 2),
		chain("ldbc_fof_hub", rowSkew, "hub", 2),
		chain("ldbc_fofof_typical", rowChains, "typical", 3),
	)

	// message is a label over posts and comments.
	const likesPost = "snb_person p join snb_likes_post l on l.personid = p.id join snb_post m on m.id = l.postid"
	const likesComment = "snb_person p join snb_likes_comment l on l.personid = p.id join snb_comment m on m.id = l.commentid"
	cases = append(cases,
		newCase("ldbc_likes", rowLabels,
			"select id, cd from graph_table(snb match (p is person where p.id = {{hub}})-[is likes]->(m is message) columns (m.id as id, m.creationdate as cd)) g",
			unionAll(
				"select m.id, m.creationdate from "+likesPost+" where p.id = {{hub}}",
				"select m.id, m.creationdate from "+likesComment+" where p.id = {{hub}}")),
		newCase("ldbc_likes_creators", rowLabels,
			"select count(*), sum(id) from graph_table(snb match (p is person where p.id = {{hub}})-[is likes]->(m is message)-[is has_creator]->(c is person) columns (c.id as id)) g",
			"select count(*), sum(id) from ("+unionAll(
				"select c.id from "+likesPost+" join snb_post_creator h on h.postid = m.id join snb_person c on c.id = h.personid where p.id = {{hub}}",
				"select c.id from "+likesComment+" join snb_comment_creator h on h.commentid = m.id join snb_person c on c.id = h.personid where p.id = {{hub}}")+") u"),
		// Post and comment IDs share one space, so the comment branch is
		// planned and scanned but matches nothing.
		newCase("ldbc_replies", rowLabels,
			"select count(*), sum(id) from graph_table(snb match (m is message where m.id = {{post}})<-[is reply_of]-(c is cmt) columns (c.id as id)) g",
			"select count(*), sum(id) from ("+unionAll(
				"select c.id from snb_post m join snb_reply_post r on r.postid = m.id join snb_comment c on c.id = r.commentid where m.id = {{post}}",
				"select c.id from snb_comment m join snb_reply_comment r on r.parentid = m.id join snb_comment c on c.id = r.commentid where m.id = {{post}}")+") u",
			// Knowing that the message is a post.
			"select count(*), sum(c.id) from snb_post m join snb_reply_post r on r.postid = m.id join snb_comment c on c.id = r.commentid where m.id = {{post}}"),
		newCase("ldbc_replies_depth2", rowLabels,
			"select count(*), sum(id) from graph_table(snb match (m is message where m.id = {{post}})<-[is reply_of]-(c1 is cmt)<-[is reply_of]-(c2 is cmt) columns (c2.id as id)) g",
			"select count(*), sum(id) from ("+unionAll(
				"select c2.id from snb_post m join snb_reply_post r1 on r1.postid = m.id join snb_comment c1 on c1.id = r1.commentid join snb_reply_comment r2 on r2.parentid = c1.id join snb_comment c2 on c2.id = r2.commentid where m.id = {{post}}",
				"select c2.id from snb_comment m join snb_reply_comment r1 on r1.parentid = m.id join snb_comment c1 on c1.id = r1.commentid join snb_reply_comment r2 on r2.parentid = c1.id join snb_comment c2 on c2.id = r2.commentid where m.id = {{post}}")+") u"),
	)
	return cases
}
