grammar MySQL;

// ---------- Top-level ----------
sqlStatements: sqlStatement (SEMICOLON sqlStatement)* SEMICOLON? EOF;
sqlStatement: ddlStatement | dmlStatement | dqlStatement | useStatement | showStatement | analyzeStatement | explainStatement;

// ---------- USE ----------
useStatement: USE databaseName;

// ---------- SHOW ----------
showStatement
    : SHOW DATABASES                                      # showDatabases
    | SHOW TABLES (FROM databaseName)?                     # showTables
    | SHOW PROCESSLIST                                     # showProcessList
    | SHOW BACKENDS                                        # showBackends
    | SHOW TABLET STATUS FROM tableName                    # showTabletStatus
    | DESCRIBE tableName                                   # descTable
    | SHOW CREATE TABLE tableName                          # showCreateTable
    ;

// ---------- ANALYZE ----------
analyzeStatement: ANALYZE TABLE tableName                    # analyzeTable;

// ---------- EXPLAIN ----------
explainStatement: EXPLAIN dqlStatement                       # explainStmt;

// ---------- DDL ----------
ddlStatement
    : CREATE DATABASE (IF NOT EXISTS)? databaseName       # createDatabase
    | DROP DATABASE (IF EXISTS)? databaseName             # dropDatabase
    | CREATE TABLE (IF NOT EXISTS)? tableName
        LPAREN columnDefinitionList RPAREN
        keysTypeClause?
        partitionClause?
        distributionClause?
        propertiesClause?                                 # createTable
    | DROP TABLE (IF EXISTS)? tableName                   # dropTable
    | ALTER TABLE tableName alterClause                    # alterTable
    | CREATE MATERIALIZED VIEW identifier AS dqlStatement  # createMaterializedView
    | DROP MATERIALIZED VIEW identifier ON tableName       # dropMaterializedView
    | TRUNCATE TABLE tableName                             # truncateTable
    ;

alterClause
    : ADD COLUMN? columnDefinition                         # addColumn
    | DROP COLUMN? columnName                              # dropColumn
    ;

columnDefinitionList: columnDefinition (COMMA columnDefinition)*;
columnDefinition: columnName dataType (NOT NULL_)? (DEFAULT defaultValue)?;

dataType
    : BOOLEAN_TYPE | INT_TYPE | BIGINT_TYPE | FLOAT_TYPE | DOUBLE_TYPE
    | VARCHAR_TYPE (LPAREN INTEGER_LITERAL RPAREN)?
    | DATE_TYPE | TIMESTAMP_TYPE | DECIMAL_TYPE
    ;

keysTypeClause
    : DUPLICATE KEY LPAREN columnNameList RPAREN
    | UNIQUE KEY LPAREN columnNameList RPAREN
    | AGGREGATE KEY LPAREN columnNameList RPAREN
    ;

partitionClause
    : PARTITION BY RANGE LPAREN columnName RPAREN
      LPAREN partitionDefinition (COMMA partitionDefinition)* RPAREN
    ;

partitionDefinition
    : PARTITION identifier VALUES LESS THAN LPAREN expression RPAREN    # boundedPartition
    | PARTITION identifier VALUES LESS THAN MAXVALUE                     # maxvaluePartition
    ;

distributionClause
    : DISTRIBUTED BY HASH LPAREN columnNameList RPAREN BUCKETS INTEGER_LITERAL
    ;

propertiesClause
    : PROPERTIES LPAREN propertyItem (COMMA propertyItem)* RPAREN
    ;

propertyItem: STRING_LITERAL EQ STRING_LITERAL;

columnNameList: columnName (COMMA columnName)*;

// ---------- DML ----------
dmlStatement
    : INSERT INTO tableName (LPAREN columnNameList RPAREN)? VALUES valueRowList   # insertStatement
    | UPDATE tableName SET assignmentList whereClause?                             # updateStatement
    | DELETE FROM tableName whereClause?                                           # deleteStatement
    | LOAD DATA INFILE STRING_LITERAL INTO TABLE tableName
        (COLUMNS TERMINATED BY STRING_LITERAL)?
        (LINES TERMINATED BY STRING_LITERAL)?
        (LPAREN columnNameList RPAREN)?                                            # loadDataStatement
    ;

valueRowList: valueRow (COMMA valueRow)*;
valueRow: LPAREN expression (COMMA expression)* RPAREN;

assignmentList: assignment (COMMA assignment)*;
assignment: columnName EQ expression;

// ---------- DQL ----------
dqlStatement
    : selectClause (UNION ALL selectClause)+              # unionStatement
    | selectClause                                        # singleSelect
    ;

selectClause
    : SELECT DISTINCT? selectItemList
      FROM tableRefList
      whereClause?
      groupByClause?
      havingClause?
      orderByClause?
      limitClause?
    ;

selectItemList: selectItem (COMMA selectItem)*;
selectItem
    : STAR                                                # selectStar
    | expression (AS? alias)?                             # selectExpr
    ;

tableRefList: tableRef (joinClause)*;
joinClause: joinType? JOIN tableRef ON expression;
joinType: INNER | LEFT OUTER? | RIGHT OUTER?;

tableRef: tableName (AS? alias)?;

whereClause: WHERE expression;
groupByClause: GROUP BY expressionList;
havingClause: HAVING expression;
orderByClause: ORDER BY orderByElement (COMMA orderByElement)*;
orderByElement: expression (ASC | DESC)?;
limitClause: LIMIT INTEGER_LITERAL (OFFSET INTEGER_LITERAL)?;

// ---------- Expressions ----------
expressionList: expression (COMMA expression)*;

expression
    : expression (STAR | DIVIDE) expression               # mulDivExpr
    | expression (PLUS | MINUS) expression                # addSubExpr
    | expression comparisonOp expression                  # comparisonExpr
    | expression IS NOT? NULL_                            # isNullExpr
    | expression NOT? BETWEEN expression AND expression   # betweenExpr
    | expression NOT? IN LPAREN expressionList RPAREN     # inListExpr
    | expression NOT? LIKE expression                     # likeExpr
    | CASE whenClause+ (ELSE expression)? END             # caseExpr
    | CAST LPAREN expression AS dataType RPAREN           # castExpr
    | NOT expression                                      # notExpr
    | expression AND expression                           # andExpr
    | expression OR expression                            # orExpr
    | MINUS expression                                    # unaryMinusExpr
    | functionCall                                        # functionExpr
    | columnRef                                           # columnRefExpr
    | literal                                             # literalExpr
    | LPAREN expression RPAREN                            # parenExpr
    ;

whenClause: WHEN expression THEN expression;

comparisonOp: EQ | NE | NE2 | LT | LE | GT | GE;

functionCall
    : functionName LPAREN STAR RPAREN                     # starFunction
    | functionName LPAREN expressionList? RPAREN          # regularFunction
    ;

functionName: IDENTIFIER;
columnRef: (tableName DOT)? columnName;
tableName: (databaseName DOT)? identifier;
databaseName: identifier;
columnName: identifier;
alias: identifier;
defaultValue: literal;
identifier: IDENTIFIER | nonReservedKeyword;

literal
    : INTEGER_LITERAL                                     # intLiteral
    | DECIMAL_LITERAL                                     # decimalLiteral
    | STRING_LITERAL                                      # stringLiteral
    | NULL_                                               # nullLiteral
    | TRUE                                                # trueLiteral
    | FALSE                                               # falseLiteral
    ;

nonReservedKeyword
    : DATABASE | DATABASES | TABLES | KEY | HASH | BUCKETS
    | DISTRIBUTED | DUPLICATE | AGGREGATE | UNIQUE
    | IF | EXISTS | OFFSET | ANALYZE | PROPERTIES | PROCESSLIST
    | LOAD | DATA | INFILE | COLUMNS | TERMINATED | LINES
    | RANGE | LESS | THAN | MAXVALUE | PARTITION | DISTINCT
    | UNION | ALL | ALTER | COLUMN | ADD
    | BETWEEN | IN | LIKE | CAST | EXPLAIN | DESCRIBE | TRUNCATE
    | CASE | WHEN | THEN | ELSE | END
    | BACKENDS | TABLET | STATUS
    ;

// ---------- Keywords ----------
SELECT: S E L E C T;
FROM: F R O M;
WHERE: W H E R E;
AND: A N D;
OR: O R;
NOT: N O T;
AS: A S;
INSERT: I N S E R T;
INTO: I N T O;
VALUES: V A L U E S;
CREATE: C R E A T E;
DROP: D R O P;
DATABASE: D A T A B A S E;
DATABASES: D A T A B A S E S;
TABLE: T A B L E;
TABLES: T A B L E S;
USE: U S E;
SHOW: S H O W;
IF: I F;
EXISTS: E X I S T S;
NULL_: N U L L;
TRUE: T R U E;
FALSE: F A L S E;
DEFAULT: D E F A U L T;
GROUP: G R O U P;
BY: B Y;
ORDER: O R D E R;
HAVING: H A V I N G;
ASC: A S C;
DESC: D E S C;
LIMIT: L I M I T;
OFFSET: O F F S E T;
IS: I S;
KEY: K E Y;
HASH: H A S H;
BUCKETS: B U C K E T S;
DISTRIBUTED: D I S T R I B U T E D;
DUPLICATE: D U P L I C A T E;
AGGREGATE: A G G R E G A T E;
UNIQUE: U N I Q U E;
JOIN: J O I N;
INNER: I N N E R;
LEFT: L E F T;
RIGHT: R I G H T;
OUTER: O U T E R;
ON: O N;
UPDATE: U P D A T E;
SET: S E T;
DELETE: D E L E T E;
ANALYZE: A N A L Y Z E;
PROPERTIES: P R O P E R T I E S;
PROCESSLIST: P R O C E S S L I S T;
MATERIALIZED: M A T E R I A L I Z E D;
VIEW: V I E W;
LOAD: L O A D;
DATA: D A T A;
INFILE: I N F I L E;
COLUMNS: C O L U M N S;
TERMINATED: T E R M I N A T E D;
LINES: L I N E S;
RANGE: R A N G E;
LESS: L E S S;
THAN: T H A N;
MAXVALUE: M A X V A L U E;
PARTITION: P A R T I T I O N;
DISTINCT: D I S T I N C T;
UNION: U N I O N;
ALL: A L L;
ALTER: A L T E R;
COLUMN: C O L U M N;
ADD: A D D;
BETWEEN: B E T W E E N;
LIKE: L I K E;
CAST: C A S T;
EXPLAIN: E X P L A I N;
DESCRIBE: D E S C R I B E;
TRUNCATE: T R U N C A T E;
CASE: C A S E;
WHEN: W H E N;
THEN: T H E N;
ELSE: E L S E;
END: E N D;
IN: I N;
BACKENDS: B A C K E N D S;
TABLET: T A B L E T;
STATUS: S T A T U S;

// Data types
BOOLEAN_TYPE: B O O L E A N;
INT_TYPE: I N T (E G E R)?;
BIGINT_TYPE: B I G I N T;
FLOAT_TYPE: F L O A T;
DOUBLE_TYPE: D O U B L E;
VARCHAR_TYPE: V A R C H A R;
DATE_TYPE: D A T E;
TIMESTAMP_TYPE: T I M E S T A M P;
DECIMAL_TYPE: D E C I M A L;

// ---------- Operators ----------
STAR: '*';
PLUS: '+';
MINUS: '-';
DIVIDE: '/';
EQ: '=';
NE: '!=';
NE2: '<>';
LT: '<';
LE: '<=';
GT: '>';
GE: '>=';
LPAREN: '(';
RPAREN: ')';
COMMA: ',';
SEMICOLON: ';';
DOT: '.';

// ---------- Literals ----------
INTEGER_LITERAL: [0-9]+;
DECIMAL_LITERAL: [0-9]+ '.' [0-9]*;
STRING_LITERAL: '\'' (~'\'' | '\\\'')* '\'';
IDENTIFIER: [a-zA-Z_][a-zA-Z0-9_]*;

// ---------- Whitespace / Comments ----------
WS: [ \t\r\n]+ -> skip;
LINE_COMMENT: '--' ~[\r\n]* -> skip;
BLOCK_COMMENT: '/*' .*? '*/' -> skip;

// ---------- Case-insensitive fragments ----------
fragment A: [aA]; fragment B: [bB]; fragment C: [cC]; fragment D: [dD];
fragment E: [eE]; fragment F: [fF]; fragment G: [gG]; fragment H: [hH];
fragment I: [iI]; fragment J: [jJ]; fragment K: [kK]; fragment L: [lL];
fragment M: [mM]; fragment N: [nN]; fragment O: [oO]; fragment P: [pP];
fragment Q: [qQ]; fragment R: [rR]; fragment S: [sS]; fragment T: [tT];
fragment U: [uU]; fragment V: [vV]; fragment W: [wW]; fragment X: [xX];
fragment Y: [yY]; fragment Z: [zZ];
