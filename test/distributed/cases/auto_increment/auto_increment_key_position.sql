drop table if exists ai_key_pk, ai_key_unique, ai_key_ordinary, ai_key_multi, ai_key_alter, ai_key_copy;

create table ai_key_pk (grp int, seq int auto_increment, primary key (grp, seq));
create table ai_key_unique (grp int primary key, seq int auto_increment, unique key uk (grp, seq));

create table ai_key_pk (seq int auto_increment, grp int, primary key (seq, grp));
insert into ai_key_pk(grp) values (1), (1), (2), (2);
select seq, grp from ai_key_pk order by seq;

create table ai_key_ordinary (
    grp int,
    seq int auto_increment,
    primary key (grp, seq),
    key seq_head (seq)
);
insert into ai_key_ordinary(grp) values (1), (2);
drop index seq_head on ai_key_ordinary;
alter table ai_key_ordinary drop index seq_head, add key seq_replacement(seq, grp);
drop index seq_replacement on ai_key_ordinary;
select seq, grp from ai_key_ordinary order by seq;
show index from ai_key_ordinary;

create table ai_key_multi (grp int primary key, first_id int auto_increment, second_id int auto_increment);
insert into ai_key_multi(grp) values (1), (2);
create index seq_tail on ai_key_multi(grp, first_id);
create index seq_head on ai_key_multi(first_id);
create index seq_tail on ai_key_multi(grp, first_id);
create index second_tail on ai_key_multi(grp, second_id);
drop index seq_head on ai_key_multi;
drop index seq_tail on ai_key_multi;
drop index seq_head on ai_key_multi;
select grp, first_id, second_id from ai_key_multi order by grp;

create table ai_key_alter (grp int, seq int, key seq_tail(grp, seq));
insert into ai_key_alter values (1, 3);
alter table ai_key_alter modify column seq int auto_increment;
alter table ai_key_alter modify column seq int auto_increment, add key seq_head(seq);
insert into ai_key_alter(grp) values (2);
select grp, seq from ai_key_alter order by grp;

create table ai_key_copy (seq int auto_increment, grp int not null, primary key(seq, grp));
insert into ai_key_copy(grp) values (1), (2);
alter table ai_key_copy drop primary key, add primary key(grp, seq);
alter table ai_key_copy drop primary key, add primary key(grp, seq), add key seq_head(seq);
select seq, grp from ai_key_copy order by seq;

drop table ai_key_pk, ai_key_ordinary, ai_key_multi, ai_key_alter, ai_key_copy;
