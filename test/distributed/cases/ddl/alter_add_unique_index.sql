-- Attempt to create a composite unique key with VARCHAR and DATETIME, but with duplicates
DROP TABLE IF EXISTS t0;
CREATE TABLE t0(
    col1 VARCHAR(255), 
    col2 DATETIME, 
    col3 DECIMAL(10,2)
);

-- Inserting duplicate combination of col1 and col2
INSERT INTO t0 VALUES ('test', '2023-04-01 12:00:00', 123.45);
INSERT INTO t0 VALUES ('test', '2023-04-01 12:00:00', 678.90);
SELECT COUNT(*) FROM t0;

-- This next statement will fail because there is a duplicate value for (col1, col2)
ALTER TABLE t0 ADD UNIQUE KEY `unique_compound_key`(col1, col2) COMMENT 'Unique constraint for VARCHAR and DATETIME';

-- If the above statement would have succeeded, you would see information about the unique index
SHOW INDEX FROM t0;
SELECT COUNT(*) FROM t0;

DROP TABLE t0;

-- Attempt to create a composite unique key with DECIMAL and DATE, but with duplicates
DROP TABLE IF EXISTS t1;
CREATE TABLE t1(
    col1 DECIMAL(5,2), 
    col2 DATETIME, 
    col3 int
);

INSERT INTO t1 VALUES (10.55, '2023-04-01', 100);
INSERT INTO t1 VALUES (10.55, '2023-04-01', 200);
SELECT COUNT(*) FROM t1;

-- This next statement will fail due to the duplicate values for (col1, col2)
ALTER TABLE t1 ADD UNIQUE KEY `unique_decimal_date_key`(col1, col2) COMMENT 'Unique constraint for DECIMAL and DATE';

-- If the ALTER TABLE statement succeeded, this would show the unique indexes
SHOW INDEX FROM t1;
SELECT COUNT(*) FROM t1;

DROP TABLE t1;

DROP TABLE IF EXISTS t3;
create table t3 (col1 bigint primary key,col2 char(25), col3 float, col4 char(50), key num_id(col4));
insert into t3 values (1,'',20.23,'5678'),(2,'13873458290',100.00,'23');
insert into t3 values (67834,'13456789872',20.23,'5678'),(56473,'',100.00,'5678');
ALTER TABLE t3 ADD UNIQUE KEY `unique_empty_char`(col2) COMMENT 'Unique constraint for empty char';
DROP TABLE t3;

drop table if exists files_related_mph;
CREATE TABLE `files_related_mph` (
    `id` int(11) NOT NULL AUTO_INCREMENT,
    `file_id` int(11) DEFAULT NULL,
    `related_id` int(11) DEFAULT NULL,
    `related_type` varchar(255) DEFAULT NULL,
    `field` varchar(255) DEFAULT NULL,
    `order` double DEFAULT NULL,
    PRIMARY KEY (`id`),
    KEY `files_related_mph_fk` (`file_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

alter table `files_related_mph` add index `files_related_mph_oidx`(`order`);

drop table files_related_mph;

-- A failed Unicode backfill must leave both rows and allow a corrected retry.
DROP TABLE IF EXISTS unicode_uk_copy, unicode_uk;
CREATE TABLE unicode_uk(id INT PRIMARY KEY, handle VARCHAR(40) COLLATE utf8mb4_unicode_ci);
-- Unicode expansion makes this pair collide even though a simple case fold does not.
INSERT INTO unicode_uk VALUES (1,'ß'),(2,'ss');
CREATE UNIQUE INDEX uk ON unicode_uk(handle);
SELECT id FROM unicode_uk ORDER BY id;
DELETE FROM unicode_uk;
INSERT INTO unicode_uk VALUES (1,'Alice'),(2,'alice');
ALTER TABLE unicode_uk ADD UNIQUE INDEX uk(handle);
SELECT id FROM unicode_uk ORDER BY id;
DELETE FROM unicode_uk WHERE id=2;
ALTER TABLE unicode_uk ADD UNIQUE INDEX uk(handle);
SELECT id FROM unicode_uk WHERE handle='alice';
INSERT INTO unicode_uk VALUES (2,'alice');

-- UPDATE and DELETE must release the same hidden key as backfill and INSERT.
UPDATE unicode_uk SET handle='Bob' WHERE handle='ALICE';
INSERT INTO unicode_uk VALUES (2,'Alice');
DELETE FROM unicode_uk WHERE handle='alice';
INSERT INTO unicode_uk VALUES (3,'Alice'),(4,NULL),(5,NULL);
SELECT id FROM unicode_uk ORDER BY id;

-- Recreating the index, copying the schema and adding a column keep the key.
ALTER TABLE unicode_uk DROP INDEX uk;
CREATE UNIQUE INDEX uk ON unicode_uk(handle);
INSERT INTO unicode_uk VALUES (6,'alice');
CREATE TABLE unicode_uk_copy LIKE unicode_uk;
INSERT INTO unicode_uk_copy SELECT * FROM unicode_uk;
ALTER TABLE unicode_uk_copy ADD COLUMN note INT DEFAULT 7, ALGORITHM=COPY;
SELECT id FROM unicode_uk_copy WHERE handle='alice' AND note=7;
INSERT INTO unicode_uk_copy(id,handle) VALUES (6,'alice');
DROP TABLE unicode_uk_copy, unicode_uk;
