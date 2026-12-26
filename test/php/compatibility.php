<?php
// Run with PHP 8 + pdo_mysql. Set MO_DSN, MO_USER and MO_PASSWORD for a
// disposable test instance. The account needs CREATE/DROP DATABASE.
declare(strict_types=1);

$db = new PDO(getenv('MO_DSN') ?: 'mysql:host=127.0.0.1;port=6001;charset=utf8mb4',
    getenv('MO_USER') ?: 'root', getenv('MO_PASSWORD'), [
        PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
        PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_NUM,
        PDO::ATTR_EMULATE_PREPARES => true,
    ]);

function checkValue(mixed $expected, mixed $actual, string $label): void {
    if ($expected !== $actual) {
        throw new RuntimeException("$label expected " . json_encode($expected) .
            " but got " . json_encode($actual));
    }
}

function reject(PDO $db, string $sql, string $state, int $code): void {
    try {
        $db->exec($sql);
    } catch (PDOException $e) {
        checkValue([$state, $code], array_slice($e->errorInfo, 0, 2), $sql);
        return;
    }
    throw new RuntimeException("Unexpected success for $sql");
}

$name = 'php_compat_' . bin2hex(random_bytes(8));
$db->exec("CREATE DATABASE $name");
try {
    $db->exec("USE $name");
    $db->exec("SET SESSION sql_mode='ANSI_QUOTES'");
    $db->exec('CREATE TABLE "seeded" (id INT AUTO_INCREMENT PRIMARY KEY) AUTO_INCREMENT=500');
    $ddl = $db->query("SHOW CREATE TABLE seeded")->fetchColumn(1);
    checkValue(1, preg_match('/AUTO_INCREMENT\s*=\s*500\b/i', $ddl), 'ANSI_QUOTES seed');
    $db->exec("SET SESSION sql_mode='STRICT_TRANS_TABLES'");
    $db->exec("CREATE TABLE sales(region VARCHAR(10), units INT)");
    reject($db, "SELECT region, SUM(units) FROM sales GROUP BY 2", '42000', 1056);
    checkValue([], $db->query("SELECT region, SUM(units) FROM sales GROUP BY 1")->fetchAll(), 'valid ordinal');

    $db->exec("CREATE TABLE nullable_col(id INT PRIMARY KEY, v INT DEFAULT 7, other INT)");
    $db->exec("INSERT INTO nullable_col(id) VALUES (1)");
    $db->exec("ALTER TABLE nullable_col ALTER COLUMN v DROP DEFAULT");
    $ddl = $db->query("SHOW CREATE TABLE nullable_col")->fetchColumn(1);
    checkValue(0, preg_match('/`v`[^,]*DEFAULT/i', $ddl), 'dropped default in SHOW CREATE');
    reject($db, "INSERT INTO nullable_col(id) VALUES (2)", 'HY000', 1364);
    reject($db, "INSERT INTO nullable_col(id,v) VALUES (2,DEFAULT)", 'HY000', 1364);
    $db->exec("INSERT INTO nullable_col(id,v) VALUES (3,NULL)");
    $db->exec("ALTER TABLE nullable_col ALTER COLUMN v SET DEFAULT 9");
    $db->exec("INSERT INTO nullable_col(id) VALUES (4)");
    checkValue([[1,7,null],[3,null,null],[4,9,null]],
        $db->query("SELECT * FROM nullable_col ORDER BY id")->fetchAll(), 'nullable defaults');

    $other = $name . '_other';
    $db->exec("CREATE DATABASE $other");
    try {
        foreach ([$name, $other] as $schema) {
            $db->exec("USE $schema");
            $db->exec("CREATE TABLE parent_fk(id INT PRIMARY KEY)");
            $db->exec("CREATE TABLE child_fk(id INT PRIMARY KEY, p INT,
                CONSTRAINT fk_parent FOREIGN KEY(p) REFERENCES parent_fk(id))");
        }
        checkValue([['1','1'],['1','1']], $db->query("SELECT CAST(ordinal_position AS CHAR),
            CAST(position_in_unique_constraint AS CHAR) FROM information_schema.key_column_usage
            WHERE table_schema IN ('$name','$other') AND table_name='child_fk'
            AND constraint_name='fk_parent'")->fetchAll(), 'schema-local FK positions');
    } finally {
        $db->exec("USE $name");
        $db->exec("DROP DATABASE $other");
    }
    $db->exec("SET SESSION sql_mode=DEFAULT");
    $db->exec("CREATE TABLE par(i INT AUTO_INCREMENT PRIMARY KEY, s VARCHAR(24),
               utf8_s VARCHAR(24) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
               utf8_ci VARCHAR(24) COLLATE utf8mb4_general_ci, utf8_ai VARCHAR(20) COLLATE utf8mb4_0900_ai_ci,
               utf8_b VARCHAR(20) COLLATE utf8_bin)
               AUTO_INCREMENT=500 DEFAULT CHARSET=latin1");
    $db->exec("INSERT INTO par(s) VALUES ('one'), ('two')");
    $ddl = $db->query("SHOW CREATE TABLE par")->fetchColumn(1);
    checkValue(1, preg_match('/AUTO_INCREMENT\s*=\s*502\b/i', $ddl), 'next id');
    checkValue([['s', 'latin1', 'latin1_swedish_ci'], ['utf8_s', 'utf8mb4', 'utf8mb4_bin'],
                 ['utf8_ci', 'utf8mb4', 'utf8mb4_general_ci'], ['utf8_ai','utf8mb4','utf8mb4_0900_ai_ci'],
                 ['utf8_b', 'utf8', 'utf8_bin']],
        $db->query("SELECT column_name,character_set_name,collation_name FROM information_schema.columns
        WHERE table_schema=database() AND table_name='par' AND column_name IN ('s','utf8_s','utf8_ci','utf8_ai','utf8_b')
        ORDER BY ordinal_position")->fetchAll(), 'inherited and explicit column charset');

    $db->exec("CREATE TABLE ai_mixed(IdNew INT AUTO_INCREMENT PRIMARY KEY, val INT) AUTO_INCREMENT=500");
    $db->exec("INSERT INTO ai_mixed(val) VALUES (1), (2)");
    $ddl = $db->query("SHOW CREATE TABLE ai_mixed")->fetchColumn(1);
    checkValue(1, preg_match('/AUTO_INCREMENT\s*=\s*502\b/i', $ddl), 'mixed-case allocator key');
    $db->exec("INSERT INTO ai_mixed(val) VALUES (3)");
    checkValue('502', $db->lastInsertId(), 'mixed-case generated id');

    $db->exec("CREATE TABLE ch(k INT PRIMARY KEY, i INT,
        CONSTRAINT f FOREIGN KEY(i) REFERENCES par(i) ON DELETE CASCADE)");
    $db->exec("INSERT INTO ch VALUES(1,500)");
    checkValue([['i','par','i']], $db->query("SELECT column_name,referenced_table_name,referenced_column_name
        FROM information_schema.key_column_usage WHERE table_schema=database()
        AND table_name='ch' AND constraint_name='f'")->fetchAll(), 'foreign key');
    checkValue(1, $db->exec("DELETE FROM par WHERE i=500"), 'direct deletes');
    checkValue(0, $db->query("SELECT count(*) FROM ch")->fetchColumn(), 'cascade');
    $db->exec("CREATE VIEW vt AS SELECT i FROM par");
    checkValue(['VIEW',null], $db->query("SELECT table_comment,table_collation FROM information_schema.tables
        WHERE table_schema=database() AND table_name='vt'")->fetch(), 'view');

    $db->exec("CREATE TABLE dc(i INT NOT NULL DEFAULT 3)");
    $db->exec("INSERT INTO dc VALUES (1)");
    $db->exec('SET SESSION div_precision_increment = 4');
    foreach (['SELECT @v := 3' => 3, 'SELECT @v' => 3, 'SELECT DEFAULT(i) FROM dc LIMIT 1' => 3,
              'SELECT LAST_INSERT_ID(77)' => 77, 'SELECT LAST_INSERT_ID()' => 77,
              'SELECT 1/3' => '0.3333', 'SELECT 50/101' => '0.4950'] as $sql => $expected) {
        checkValue($expected, $db->query($sql)->fetchColumn(), $sql);
    }
    $db->exec("SET @assignment_target = 99");
    $db->exec("PREPARE assign_stmt FROM 'SELECT @assignment_target := CAST(? AS SIGNED)'");
    foreach ([12, 27, null] as $value) {
        $sqlValue = $value ?? 'NULL';
        $db->exec("SET @assignment_input = $sqlValue");
        checkValue($value, $db->query("EXECUTE assign_stmt USING @assignment_input")->fetchColumn(),
            'text EXECUTE assignment result');
        checkValue($value, $db->query("SELECT @assignment_target")->fetchColumn(),
            'text EXECUTE stores session variable');
    }
    $db->exec("DEALLOCATE PREPARE assign_stmt");

    reject($db, "SELECT i FROM par ORDER BY 9", '42S22', 1054);
    reject($db, "SELECT i FROM par GROUP BY 9", '42S22', 1054);
    $db->exec("ALTER TABLE dc ALTER COLUMN i DROP DEFAULT");
    reject($db, "INSERT INTO dc VALUES(DEFAULT)", 'HY000', 1364);
    checkValue([[1]], $db->query("SELECT i FROM dc")->fetchAll(), 'missing default');
    checkValue(6, count($db->query("DESCRIBE par")->fetch()), 'describe');
    $db->exec("CREATE TABLE bad(j JSON,n TINYINT,d DATETIME)");
    reject($db, "INSERT INTO bad(j) VALUES ('bad')", '22032', 3140);
    reject($db, "INSERT INTO bad(n) VALUES (999)", '22003', 1264);
    reject($db, "INSERT INTO bad(d) VALUES ('2024-02-31')", '22007', 1292);
    checkValue(0, $db->query("SELECT count(*) FROM bad")->fetchColumn(), 'invalid inserts');
} finally {
    $db->exec("DROP DATABASE $name");
}
