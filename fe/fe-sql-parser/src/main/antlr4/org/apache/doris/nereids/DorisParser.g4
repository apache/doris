// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Copied from Apache Spark and modified for Apache Doris

parser grammar DorisParser;

options { tokenVocab = DorisLexer; }

@members {
    public boolean ansiSQLSyntax = false;

    private void replaceTokenByIdentifier(ParserRuleContext ctx, int stripMargins,
            boolean unescapeBackticks) {
        if (!getBuildParseTree()) {
            return;
        }
        ParserRuleContext parent = ctx.getParent();
        parent.removeLastChild();
        Token token = (Token) ctx.getChild(0).getPayload();
        CommonToken identifier = new CommonToken(
                new Pair<>(token.getTokenSource(), token.getInputStream()),
                IDENTIFIER,
                token.getChannel(),
                token.getStartIndex() + stripMargins,
                token.getStopIndex() - stripMargins);
        if (unescapeBackticks) {
            identifier.setText(identifier.getText().replace("``", "`"));
        }
        parent.addChild(new TerminalNodeImpl(identifier));
    }

    private void reportUnquotedIdentifier(ErrorIdentContext ctx) {
        throw org.apache.doris.nereids.errors.QueryParsingErrors.unquotedIdentifierError(
                ctx.getParent().getText(), ctx);
    }

    private void validateQuotedTableSuffix(Token tableEnd, TableAliasContext alias) {
        Token aliasStart = alias.getStart();
        // A suffix attached to a quoted table name otherwise becomes a base-table scan alias.
        // Keep separated or explicit dollar-prefixed aliases valid.
        if (tableEnd.getType() == BACKQUOTED_IDENTIFIER
                && aliasStart.getType() == IDENTIFIER
                && aliasStart.getText().startsWith("$")
                && tableEnd.getStopIndex() + 1 == aliasStart.getStartIndex()) {
            throw new org.apache.doris.nereids.exceptions.ParseException(
                    "A '$' suffix cannot be attached outside a quoted table name. "
                    + "Quote the full table name or separate an alias with AS or whitespace.", alias);
        }
    }

    private boolean isQueryOrganizationStart() {
        int tokenType = _input.LA(1);
        return tokenType == ORDER || tokenType == LIMIT;
    }

    private boolean isTupleLambdaBody() {
        if (_input.LA(1) != LEFT_PAREN) {
            return false;
        }
        int parenthesisDepth = 0;
        int bracketDepth = 0;
        int braceDepth = 0;
        for (int offset = 1; ; offset++) {
            int tokenType = _input.LA(offset);
            if (tokenType == Token.EOF) {
                return false;
            }
            if (tokenType == LEFT_PAREN) {
                parenthesisDepth++;
            } else if (tokenType == RIGHT_PAREN) {
                parenthesisDepth--;
                if (parenthesisDepth == 0) {
                    return false;
                }
            } else if (tokenType == LEFT_BRACKET) {
                bracketDepth++;
            } else if (tokenType == RIGHT_BRACKET) {
                bracketDepth--;
            } else if (tokenType == LEFT_BRACE) {
                braceDepth++;
            } else if (tokenType == RIGHT_BRACE) {
                braceDepth--;
            } else if (tokenType == COMMA && parenthesisDepth == 1
                    && bracketDepth == 0 && braceDepth == 0) {
                return true;
            }
        }
    }
}

multiStatements
    : SEMICOLON* statement? (SEMICOLON+ statement)* SEMICOLON* EOF
    ;

singleStatement
    : SEMICOLON* statement? SEMICOLON* EOF
    ;

expressionWithEof
    : expression EOF
    ;

propertyItemListWithEof
    : propertyItemList EOF
    ;

statement
    : statementBase # statementBaseAlias
    | CALL name=multipartIdentifier LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN #callProcedure
    | SHOW (PROCEDURE | FUNCTION) STATUS (LIKE pattern=valueExpression | whereClause)? #showProcedureStatus
    // FIXME: like should be wildWhere? FRONTEND should not contain FROM backendid
    | ADMIN? SHOW type=(FRONTEND | BACKEND) CONFIG (LIKE pattern=valueExpression)? (FROM backendId=INTEGER_VALUE)? #showConfig
    ;

statementBase
    : queryOrDmlStatement
    | createStatementDispatch
    | alterStatementDispatch
    | dropStatementDispatch
    | showStatementDispatch
    | pauseStatement
    | resumeStatement
    | cancelStatementDispatch
    | refreshStatementDispatch
    | killStatementDispatch
    | buildStatement
    | syncLoadStatement
    | stopLoadStatement
    | cleanStatement
    | setStatement
    | unsetStatement
    | recoverStatement
    | adminStatement
    | useStatement
    | analyzeStatsStatement
    | transactionStatement
    | grantRevokeStatement
    | spmStatement
    | hboStatement
    ;

// HBO manual statistics management. 'HBO' is a lexer keyword which is also listed in nonReserved,
// so it stays usable as an identifier everywhere else; the statement has to start with that token
// rather than with a plain identifier, otherwise a statement which matches no alternative at all
// (e.g. 'abcdefg') would enter these alternatives, consume the identifier and be reported as
// "no viable alternative" instead of as the plain syntax error of an unknown statement. The
// remaining words are not reserved: 'STATISTICS' and 'EXPANSION' are matched as identifiers and
// validated in the logical plan builder. The more specific STATISTICS forms come first:
// 'HBO DELETE EXPANSION <fp>' can only match the expansion alternative because the statistics
// alternative would require an extra identifier token after the scope.
hboStatement
    // 'VALUE' / 'TYPE' / 'STRUCT' are non reserved words, i.e. they are also valid identifiers, so
    // the parameter names are matched with hboWord (plain identifiers only) to keep
    // 'SET STATISTICS VALUE=1 TYPE=EXACT' distinguishable from 'SET STATISTICS VALUE=1 FINGERPRINT=..'
    : HBO SET scope=identifier? statistics=identifier
          hboSetParam+                                                 #hboSetStatistics
    | HBO DELETE staleWord=identifier statistics=identifier
          (olderWord=identifier olderThan=INTEGER_VALUE)?               #hboDeleteStaleStatistics
    | HBO DELETE scope=identifier? statistics=identifier
          fingerprintWord=hboWord EQ fingerprint=STRING_LITERAL      #hboDeleteStatistics
    | HBO SHOW scope=identifier? statistics=identifier (FULL)?
          (LIKE likePattern=STRING_LITERAL)?                           #hboShowStatistics
    ;

// one named parameter of HBO SET STATISTICS: they are collected in any order and validated in the
// logical plan builder, so a wrong, repeated or unknown parameter gives a readable error
hboSetParam
    : VALUE EQ value=(INTEGER_VALUE | DECIMAL_VALUE)                   #hboSetValue
    | TYPE EQ typeName=identifier                                      #hboSetType
    | STRUCT EQ structCanonical=STRING_LITERAL                         #hboSetStruct
    | fingerprintWord=hboWord EQ fingerprint=STRING_LITERAL            #hboSetFingerprint
    | valueWord=hboWord EQ valueName=identifier                        #hboSetWord
    // a parameter name which is not one of the words above, with any value shape, so that a typo
    // like FOO=1 is reported as an unknown parameter instead of as a parser error
    | unknownWord=hboWord EQ unknownString=STRING_LITERAL              #hboSetUnknown
    | unknownWord=hboWord EQ unknownNumber=(INTEGER_VALUE | DECIMAL_VALUE)   #hboSetUnknown
    | unknownWord=hboWord EQ unknownName=identifier                    #hboSetUnknown
    ;

// hbo parameter name: deliberately not 'identifier' (which includes the non reserved keywords)
hboWord
    : IDENTIFIER
    | quotedIdentifier
    ;

// ==================== SPM (SQL Plan Management) statements (Phase 1, design doc 6.8) ====================
// CREATE [GLOBAL | SESSION] BASELINE PLAN 'bindSql' [WITH 'planSql']
//   (the WITH clause is optional: when omitted the bindSql is also used as the planSql)
// SHOW BASELINE PLANS [LIKE 'pattern' | WHERE expression]
// ALTER BASELINE PLAN <id> [ENABLE | DISABLE]
// DROP BASELINE PLAN [IF EXISTS] <id>
spmStatement
    : CREATE (GLOBAL | SESSION)? BASELINE PLAN
        bindSql=STRING_LITERAL
        (WITH planSql=STRING_LITERAL)?                                   #createBaselinePlan
    | SHOW BASELINE PLANS wildWhere?                                     #showBaselinePlans
    | ALTER BASELINE PLAN id=INTEGER_VALUE (ENABLE | DISABLE)            #alterBaselinePlan
    | DROP BASELINE PLAN (IF EXISTS)? id=INTEGER_VALUE                   #dropBaselinePlan
    ;

queryOrDmlStatement
    : explainContext=explain? cteContext=cte?
        (queryTerm organization=queryOrganization? outFileClause?
        | dmlStatementBody[$explainContext.ctx, $cteContext.ctx])    #explainableStatement
    | nonExplainableDmlStatement        #dmlStatementAlias
    | describeStatement                 #describeStatementAlias
    | otherStatement                    #otherStatementAlias
    | loadDmlStatement                  #loadStatementAlias
    ;

createStatementDispatch
    : createStatement
    | createMaterializedViewStatement
    | createJobStatement
    | createLoadStatement
    ;

alterStatementDispatch
    : alterStatement
    | alterMaterializedViewStatement
    | alterJobStatement
    | alterConstraintStatement
    | alterStatsStatement
    ;

dropStatementDispatch
    : dropStatement
    | dropMaterializedViewStatement
    | dropJobStatement
    | dropStatsStatement
    ;

showStatementDispatch
    : showStatement
    | showMaterializedViewStatement
    | showConstraintStatement
    | showLoadStatement
    | showStatsStatement
    ;

pauseStatement
    : pauseMaterializedViewStatement
    | pauseJobStatement
    | pauseLoadStatement
    ;

resumeStatement
    : resumeMaterializedViewStatement
    | resumeJobStatement
    | resumeLoadStatement
    ;

cancelStatementDispatch
    : cancelMaterializedViewStatement
    | cancelJobStatement
    | cancelStatement
    ;

refreshStatementDispatch
    : refreshMaterializedViewStatement
    | refreshStatement
    ;

killStatementDispatch
    : killStatement
    | killStatsStatement
    ;

createMaterializedViewStatement
    : CREATE MATERIALIZED VIEW (IF NOT EXISTS)? mvName=multipartIdentifier
        (LEFT_PAREN cols=simpleColumnDefs RIGHT_PAREN)? buildMode?
        (REFRESH refreshPolicy? refreshTrigger?)?
        ((DUPLICATE)? KEY keys=identifierList)?
        (COMMENT STRING_LITERAL)?
        (PARTITION BY LEFT_PAREN mvPartition RIGHT_PAREN)?
        (DISTRIBUTED BY (HASH hashKeys=identifierList | RANDOM)
        (BUCKETS (INTEGER_VALUE | AUTO))?)?
        propertyClause?
        AS? query                                                                               #createMTMV
    ;

refreshMaterializedViewStatement
    : explain REFRESH MATERIALIZED VIEW mvName=multipartIdentifier
        explainRefreshPolicy                                                                     #explainRefreshMTMV
    | REFRESH MATERIALIZED VIEW mvName=multipartIdentifier INCREMENTAL WITH DRY RUN
        limitClause?                                                                              #refreshMTMVDryRun
    | REFRESH MATERIALIZED VIEW mvName=multipartIdentifier
        (partitionSpec | refreshPolicy)                                                           #refreshMTMV
    ;

alterMaterializedViewStatement
    : ALTER MATERIALIZED VIEW mvName=multipartIdentifier ((RENAME renameNewName=multipartIdentifier)
        | (REFRESH (refreshPolicy | refreshTrigger | refreshPolicy refreshTrigger))
        | REPLACE WITH MATERIALIZED VIEW replaceNewName=identifier propertyClause?
        | (SET  LEFT_PAREN fileProperties=propertyItemList RIGHT_PAREN))                        #alterMTMV
    ;

dropMaterializedViewStatement
    : DROP MATERIALIZED VIEW (IF EXISTS)? mvName=multipartIdentifier
        (ON tableName=multipartIdentifier)?                                                     #dropMV
    ;

pauseMaterializedViewStatement
    : PAUSE MATERIALIZED VIEW JOB ON mvName=multipartIdentifier                                 #pauseMTMV
    ;

resumeMaterializedViewStatement
    : RESUME MATERIALIZED VIEW JOB ON mvName=multipartIdentifier                                #resumeMTMV
    ;

cancelMaterializedViewStatement
    : CANCEL MATERIALIZED VIEW TASK taskId=INTEGER_VALUE ON mvName=multipartIdentifier          #cancelMTMVTask
    ;

showMaterializedViewStatement
    : SHOW CREATE MATERIALIZED VIEW mvName=multipartIdentifier                                  #showCreateMTMV
    ;

jobFromToClause
    : FROM sourceType=identifier (LEFT_PAREN sourceProperties=propertyItemList RIGHT_PAREN)?
      TO DATABASE targetDb=identifier (LEFT_PAREN targetProperties=propertyItemList RIGHT_PAREN)?
    ;

createJobStatement
    : CREATE JOB label=multipartIdentifier jobProperties=propertyClause?
      ON (STREAMING | SCHEDULE(
            (EVERY timeInterval=INTEGER_VALUE timeUnit=identifier
            (STARTS (startTime=STRING_LITERAL | CURRENT_TIMESTAMP))?
            (ENDS endsTime=STRING_LITERAL)?)
            |
            (AT (atTime=STRING_LITERAL | CURRENT_TIMESTAMP))
            )
         )
      commentSpec?
       (jobFromToClause | DO dmlStatement )                                                                                                  #createScheduledJob
   ;

pauseJobStatement
    : PAUSE JOB WHERE (jobNameKey=identifier) EQ (jobNameValue=STRING_LITERAL)                                                               #pauseJob
    ;

alterJobStatement
    : ALTER JOB (jobName=multipartIdentifier)
               (propertyClause | dmlStatement | propertyClause dmlStatement
               | jobFromToClause | propertyClause jobFromToClause)                                                                           #alterJob
    ;

dropJobStatement
    : DROP JOB (IF EXISTS)? WHERE (jobNameKey=identifier) EQ (jobNameValue=STRING_LITERAL)                                                    #dropJob
    ;

resumeJobStatement
    : RESUME JOB WHERE (jobNameKey=identifier) EQ (jobNameValue=STRING_LITERAL)                                                              #resumeJob
    ;

cancelJobStatement
    : CANCEL TASK WHERE (jobNameKey=identifier) EQ (jobNameValue=STRING_LITERAL)
        AND (taskIdKey=identifier) EQ (taskIdValue=INTEGER_VALUE)                                                                             #cancelJobTask
    ;

alterConstraintStatement
    : ALTER TABLE table=multipartIdentifier
        ADD CONSTRAINT constraintName=errorCapturingIdentifier
        constraint                                                        #addConstraint
    | ALTER TABLE table=multipartIdentifier
        DROP CONSTRAINT constraintName=errorCapturingIdentifier           #dropConstraint
    ;

showConstraintStatement
    : SHOW CONSTRAINTS FROM table=multipartIdentifier                     #showConstraint
    ;

optSpecBranch
    : ATSIGN BRANCH LEFT_PAREN name=identifier RIGHT_PAREN
    ;

dmlStatement
    : explainContext=explain? cteContext=cte?
        dmlStatementBody[$explainContext.ctx, $cteContext.ctx]      #explainableDmlStatement
    | nonExplainableDmlStatement                                   #nonExplainableDmlStatementAlias
    ;

dmlStatementBody[ExplainContext explainContext, CteContext cteContext]
    : INSERT INTO tvfName=identifier
        LEFT_PAREN tvfProperties=propertyItemList RIGHT_PAREN
        (WITH LABEL labelName=identifier)?
        query                                                          #insertIntoTVF
    | INSERT (INTO | OVERWRITE TABLE)
        (tableName=multipartIdentifier (optSpecBranch)? | DORIS_INTERNAL_TABLE_ID LEFT_PAREN tableId=INTEGER_VALUE RIGHT_PAREN)
        partitionSpec?  // partition define
        (WITH LABEL labelName=identifier)? cols=identifierList?  // label and columns define
        (LEFT_BRACKET hints=identifierSeq RIGHT_BRACKET)?  // hint define
        query                                                          #insertTable
    | UPDATE tableName=multipartIdentifier tableAlias
        SET updateAssignmentSeq
        fromClause?
        whereClause?
        organization=queryOrganization?                                #update
    | DELETE FROM tableName=multipartIdentifier
        partitionSpec? tableAlias
        (USING relations)?
        whereClause?
        organization=queryOrganization?                                #delete
    | MERGE INTO targetTable=multipartIdentifier
        (AS? identifier)? USING srcRelation=relationPrimary
        ON expression
        (mergeMatchedClause | mergeNotMatchedClause)+                   #mergeInto
    ;

nonExplainableDmlStatement
    : LOAD LABEL lableName=multipartIdentifier
        LEFT_PAREN dataDescs+=dataDesc (COMMA dataDescs+=dataDesc)* RIGHT_PAREN
        (withRemoteStorageSystem)?
        propertyClause?
        (commentSpec)?                                                 #load
    | EXPORT TABLE tableName=multipartIdentifier
        (PARTITION partition=identifierList)?
        (whereClause)?
        TO filePath=STRING_LITERAL
        (propertyClause)?
        (withRemoteStorageSystem)?                                     #export
    | COPY INTO selectHint? name=multipartIdentifier columns=identifierList? FROM
            (stageAndPattern | (LEFT_PAREN SELECT selectColumnClause
                FROM stageAndPattern whereClause? RIGHT_PAREN))
            properties=propertyClause?                                 #copyInto
    | TRUNCATE TABLE multipartIdentifier specifiedPartition?  FORCE?   #truncateTable
    ;

mergeMatchedClause
    : WHEN MATCHED (AND casePredicate=expression)? THEN
        (UPDATE SET updateAssignmentSeq | DELETE)
    ;

mergeNotMatchedClause
    : WHEN NOT MATCHED (AND casePredicate=expression)? THEN
        INSERT cols=identifierList? VALUES rowConstructor
    ;

createStatement
    : CREATE (EXTERNAL | TEMPORARY)? TABLE (IF NOT EXISTS)? name=multipartIdentifier
        ((ctasCols=identifierList)? | (LEFT_PAREN columnDefs (COMMA indexDefs)? COMMA? RIGHT_PAREN))
        (ENGINE EQ engine=identifier)?
        ((AGGREGATE | UNIQUE | DUPLICATE) KEY keys=identifierList)?
        (ORDER BY LEFT_PAREN sortItems+=sortItem (COMMA sortItems+=sortItem)* RIGHT_PAREN)?
        (COMMENT STRING_LITERAL)?
        (partition=partitionTable)?
        (DISTRIBUTED BY (HASH hashKeys=identifierList | RANDOM)
        (BUCKETS (INTEGER_VALUE | autoBucket=AUTO))?)?
        (ROLLUP LEFT_PAREN rollupDefs RIGHT_PAREN)?
        properties=propertyClause?
        (BROKER extProperties=propertyClause)?
        (AS? query)?                                                      #createTable
    | CREATE (OR REPLACE)? VIEW (IF NOT EXISTS)? name=multipartIdentifier
        (LEFT_PAREN cols=simpleColumnDefs RIGHT_PAREN)?
        (COMMENT STRING_LITERAL)? AS? query                               #createView
    | CREATE (OR REPLACE)? STREAM (IF NOT EXISTS)? name=multipartIdentifier
            ON TABLE baseTable=multipartIdentifier
            (COMMENT STRING_LITERAL)?
            properties=propertyClause?                                    #createStream
    | CREATE FILE name=STRING_LITERAL
        ((FROM | IN) database=identifier)? properties=propertyClause            #createFile
    | CREATE (EXTERNAL | TEMPORARY)? TABLE (IF NOT EXISTS)? name=multipartIdentifier
        LIKE existedTable=multipartIdentifier
        (WITH ROLLUP (rollupNames=identifierList)?)?                      #createTableLike
    | CREATE ROLE (IF NOT EXISTS)? name=identifierOrText (COMMENT STRING_LITERAL)?    #createRole
    | CREATE AUTHENTICATION INTEGRATION (IF NOT EXISTS)? integrationName=identifier
        properties=propertyClause commentSpec?                                  #createAuthenticationIntegration
    | CREATE ROLE MAPPING (IF NOT EXISTS)? mappingName=identifier
        ON AUTHENTICATION INTEGRATION integrationName=identifier
        rules+=roleMappingRuleClause (COMMA rules+=roleMappingRuleClause)*
        commentSpec?                                                            #createRoleMapping
    | CREATE WORKLOAD GROUP (IF NOT EXISTS)?
        name=identifierOrText (FOR computeGroup=identifierOrText)? properties=propertyClause? #createWorkloadGroup
    | CREATE CATALOG (IF NOT EXISTS)? catalogName=identifier
        (WITH RESOURCE resourceName=identifier)?
        (COMMENT STRING_LITERAL)? properties=propertyClause?                    #createCatalog
    | CREATE ROW POLICY (IF NOT EXISTS)? name=identifier
        ON table=multipartIdentifier
        AS type=(RESTRICTIVE | PERMISSIVE)
        TO (user=userIdentify | ROLE roleName=identifierOrText)
        USING LEFT_PAREN booleanExpression RIGHT_PAREN                    #createRowPolicy
    | CREATE STORAGE POLICY (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                              #createStoragePolicy
    | CREATE INDEX (IF NOT EXISTS)? name=identifier
        ON tableName=multipartIdentifier identifierList
        (USING indexType=(BLOOMFILTER | NGRAM_BF | INVERTED | ANN))?
        properties=propertyClause? (COMMENT STRING_LITERAL)?                    #createIndex
    | CREATE WORKLOAD POLICY (IF NOT EXISTS)? name=identifierOrText
        (CONDITIONS LEFT_PAREN workloadPolicyConditions RIGHT_PAREN)?
        (ACTIONS LEFT_PAREN workloadPolicyActions RIGHT_PAREN)?
        properties=propertyClause?                                              #createWorkloadPolicy
    | CREATE SQL_BLOCK_RULE (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                        #createSqlBlockRule
    | CREATE ENCRYPTKEY (IF NOT EXISTS)? multipartIdentifier AS STRING_LITERAL  #createEncryptkey
    | CREATE statementScope?
            (TABLES | AGGREGATE)? FUNCTION (IF NOT EXISTS)?
            functionIdentifier LEFT_PAREN dataTypeList? RIGHT_PAREN
            RETURNS returnType=dataType (INTERMEDIATE intermediateType=dataType)?
            properties=propertyClause?
            (AS functionCode=dollarQuotedString)?                                   #createUserDefineFunction
    | CREATE statementScope? ALIAS FUNCTION (IF NOT EXISTS)?
            functionIdentifier LEFT_PAREN dataTypeList? RIGHT_PAREN
            WITH PARAMETER LEFT_PAREN parameters=identifierSeq? RIGHT_PAREN
            AS expression                                                           #createAliasFunction
    | CREATE USER (IF NOT EXISTS)? grantUserIdentify
            (SUPERUSER | DEFAULT ROLE role=STRING_LITERAL)?
            passwordOption requireClause? commentSpec?                              #createUser
    | CREATE (DATABASE | SCHEMA) (IF NOT EXISTS)? name=multipartIdentifier
              properties=propertyClause?                                            #createDatabase
    | CREATE (READ ONLY)? REPOSITORY name=identifier WITH storageBackend            #createRepository
    | CREATE EXTERNAL? RESOURCE (IF NOT EXISTS)?
            name=identifierOrText properties=propertyClause?                        #createResource
    | CREATE DICTIONARY (IF NOT EXISTS)? name = multipartIdentifier
		USING source = multipartIdentifier
		LEFT_PAREN dictionaryColumnDefs RIGHT_PAREN
        LAYOUT LEFT_PAREN layoutType=identifier RIGHT_PAREN
        properties=propertyClause?         # createDictionary
    | CREATE STAGE (IF NOT EXISTS)? name=identifier properties=propertyClause?      #createStage
    | CREATE STORAGE VAULT (IF NOT EXISTS)?
        name=identifierOrText properties=propertyClause?                            #createStorageVault
    | CREATE INVERTED INDEX ANALYZER (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                                  #createIndexAnalyzer
    | CREATE INVERTED INDEX TOKENIZER (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                                  #createIndexTokenizer
    | CREATE INVERTED INDEX TOKEN_FILTER (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                                  #createIndexTokenFilter
    | CREATE INVERTED INDEX CHAR_FILTER (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                                  #createIndexCharFilter
    | CREATE INVERTED INDEX NORMALIZER (IF NOT EXISTS)?
        name=identifier properties=propertyClause?                                  #createIndexNormalizer
    ;

buildStatement
    : BUILD INDEX (name=identifier)? ON tableName=multipartIdentifier
        partitionSpec?                                                          #buildIndex
    ;

dictionaryColumnDefs:
	dictionaryColumnDef (COMMA dictionaryColumnDef)*;

dictionaryColumnDef:
	colName = identifier columnType = (KEY | VALUE) ;

alterStatement
    : ALTER SYSTEM alterSystemClause                                                        #alterSystem
    | ALTER VIEW name=multipartIdentifier
      (MODIFY commentSpec |
      (LEFT_PAREN cols=simpleColumnDefs RIGHT_PAREN)?
      (COMMENT STRING_LITERAL)? AS query)                                                   #alterView
    | ALTER CATALOG name=identifier RENAME newName=identifier                               #alterCatalogRename
    | ALTER ROLE role=identifierOrText commentSpec                                          #alterRole
    | ALTER STORAGE VAULT name=multipartIdentifier properties=propertyClause                #alterStorageVault
    | ALTER WORKLOAD GROUP name=identifierOrText (FOR computeGroup=identifierOrText)?
        properties=propertyClause?                                                          #alterWorkloadGroup
    | ALTER COMPUTE GROUP name=identifierOrText
        properties=propertyClause?                                                          #alterComputeGroup
    | ALTER CATALOG name=identifier SET PROPERTIES
        LEFT_PAREN propertyItemList RIGHT_PAREN                                             #alterCatalogProperties        
    | ALTER AUTHENTICATION INTEGRATION integrationName=identifier
        SET properties=propertyClause                                                       #alterAuthenticationIntegrationProperties
    | ALTER AUTHENTICATION INTEGRATION integrationName=identifier
        UNSET properties=propertyKeyClause                                                  #alterAuthenticationIntegrationUnsetProperties
    | ALTER AUTHENTICATION INTEGRATION integrationName=identifier
        SET COMMENT comment=STRING_LITERAL                                                   #alterAuthenticationIntegrationComment
    | ALTER WORKLOAD POLICY name=identifierOrText
        properties=propertyClause?                                                          #alterWorkloadPolicy
    | ALTER SQL_BLOCK_RULE name=identifier properties=propertyClause?                       #alterSqlBlockRule
    | ALTER CATALOG name=identifier MODIFY COMMENT comment=STRING_LITERAL                   #alterCatalogComment
    | ALTER STREAM name=multipartIdentifier
        (SET | MODIFY) COMMENT comment=STRING_LITERAL                                       #alterStreamComment
    | ALTER DATABASE name=identifier RENAME newName=identifier                              #alterDatabaseRename
    | ALTER STORAGE POLICY name=identifierOrText
        properties=propertyClause                                                           #alterStoragePolicy
    | ALTER TABLE tableName=multipartIdentifier
        alterTableClause (COMMA alterTableClause)*                                          #alterTable
    | ALTER TABLE tableName=multipartIdentifier EXECUTE actionName=identifier
        LEFT_PAREN propertyItemList? RIGHT_PAREN partitionSpec? (WHERE whereExpression=booleanExpression)?  #alterTableExecute
    | ALTER TABLE tableName=multipartIdentifier ADD ROLLUP
        addRollupClause (COMMA addRollupClause)*                                            #alterTableAddRollup
    | ALTER TABLE tableName=multipartIdentifier DROP ROLLUP
        dropRollupClause (COMMA dropRollupClause)*                                          #alterTableDropRollup
    | ALTER TABLE name=multipartIdentifier
        SET LEFT_PAREN propertyItemList RIGHT_PAREN                                         #alterTableProperties
    | ALTER DATABASE name=identifier SET (DATA | REPLICA | TRANSACTION)
            QUOTA (quota=identifier | INTEGER_VALUE)                                        #alterDatabaseSetQuota
    | ALTER DATABASE name=identifier SET PROPERTIES
            LEFT_PAREN propertyItemList RIGHT_PAREN                                         #alterDatabaseProperties
    | ALTER SYSTEM RENAME COMPUTE GROUP name=identifier newName=identifier                  #alterSystemRenameComputeGroup
    | ALTER RESOURCE name=identifierOrText properties=propertyClause?                       #alterResource
    | ALTER REPOSITORY name=identifier properties=propertyClause?                           #alterRepository
    | ALTER ROUTINE LOAD FOR name=multipartIdentifier 
            (loadProperty (COMMA loadProperty)*)?
            properties=propertyClause?
            (FROM type=identifier LEFT_PAREN propertyItemList RIGHT_PAREN)?                 #alterRoutineLoad
    | ALTER COLOCATE GROUP name=multipartIdentifier
        SET LEFT_PAREN propertyItemList RIGHT_PAREN                                         #alterColocateGroup
    | ALTER USER (IF EXISTS)? grantUserIdentify
        (retainCurrent=RETAIN CURRENT PASSWORD | discardOld=DISCARD OLD PASSWORD)?
        passwordOption requireClause? commentSpec?                                          #alterUser
    ;

dropStatement
    : DROP CATALOG RECYCLE BIN WHERE idType=STRING_LITERAL EQ id=INTEGER_VALUE  #dropCatalogRecycleBin
    | DROP ENCRYPTKEY (IF EXISTS)? name=multipartIdentifier                     #dropEncryptkey
    | DROP ROLE (IF EXISTS)? name=identifierOrText                              #dropRole
    | DROP SQL_BLOCK_RULE (IF EXISTS)? identifierSeq                            #dropSqlBlockRule
    | DROP USER (IF EXISTS)? userIdentify                                       #dropUser
    | DROP STORAGE POLICY (IF EXISTS)? name=identifier                          #dropStoragePolicy
    | DROP WORKLOAD GROUP (IF EXISTS)? name=identifierOrText (FOR computeGroup=identifierOrText)?                    #dropWorkloadGroup
    | DROP CATALOG (IF EXISTS)? name=identifier                                 #dropCatalog
    | DROP AUTHENTICATION INTEGRATION (IF EXISTS)? name=identifier              #dropAuthenticationIntegration
    | DROP ROLE MAPPING (IF EXISTS)? name=identifier                            #dropRoleMapping
    | DROP FILE name=STRING_LITERAL
        ((FROM | IN) database=identifier)? properties=propertyClause            #dropFile
    | DROP WORKLOAD POLICY (IF EXISTS)? name=identifierOrText                   #dropWorkloadPolicy
    | DROP REPOSITORY name=identifier                                           #dropRepository
    | DROP TEMPORARY? TABLE (IF EXISTS)? name=multipartIdentifier FORCE?        #dropTable
    | DROP (DATABASE | SCHEMA) (IF EXISTS)? name=multipartIdentifier FORCE?     #dropDatabase
    | DROP statementScope? FUNCTION (IF EXISTS)?
        functionIdentifier LEFT_PAREN functionArguments? RIGHT_PAREN            #dropFunction
    | DROP INDEX (IF EXISTS)? name=identifier ON tableName=multipartIdentifier
        partitionSpec?                                                            #dropIndex
    | DROP RESOURCE (IF EXISTS)? name=identifierOrText                          #dropResource
    | DROP ROW POLICY (IF EXISTS)? policyName=identifier
        ON tableName=multipartIdentifier
        (FOR (userIdentify | ROLE roleName=identifier))?                        #dropRowPolicy
    | DROP DICTIONARY (IF EXISTS)? name=multipartIdentifier                     #dropDictionary
    | DROP STAGE (IF EXISTS)? name=identifier                                   #dropStage
    | DROP VIEW (IF EXISTS)? name=multipartIdentifier                           #dropView
    | DROP INVERTED INDEX ANALYZER (IF EXISTS)? name=identifier                 #dropIndexAnalyzer
    | DROP INVERTED INDEX TOKENIZER (IF EXISTS)? name=identifier                #dropIndexTokenizer
    | DROP INVERTED INDEX TOKEN_FILTER (IF EXISTS)? name=identifier             #dropIndexTokenFilter
    | DROP INVERTED INDEX CHAR_FILTER (IF EXISTS)? name=identifier              #dropIndexCharFilter
    | DROP INVERTED INDEX NORMALIZER (IF EXISTS)? name=identifier               #dropIndexNormalizer
    | DROP STREAM (IF EXISTS)? name=multipartIdentifier FORCE?                  #dropStream
    ;

showStatement
    : SHOW statementScope? VARIABLES wildWhere?                                     #showVariables
    | SHOW AUTHORS                                                                  #showAuthors
    | SHOW ALTER TABLE (ROLLUP | (MATERIALIZED VIEW) | COLUMN)
        ((FROM | IN) database=multipartIdentifier)? wildWhere?
        sortClause? limitClause?                                                    #showAlterTable
    | SHOW CREATE (DATABASE | SCHEMA) name=multipartIdentifier                      #showCreateDatabase
    | SHOW BACKUP ((FROM | IN) database=identifier)? wildWhere?                     #showBackup
    | SHOW BROKER                                                                   #showBroker
    | SHOW BUILD INDEX ((FROM | IN) database=identifier)?
        wildWhere? sortClause? limitClause?                                         #showBuildIndex
    | SHOW DYNAMIC PARTITION TABLES ((FROM | IN) database=multipartIdentifier)?     #showDynamicPartition
    | SHOW EVENTS ((FROM | IN) database=multipartIdentifier)? wildWhere?            #showEvents
    | SHOW EXPORT ((FROM | IN) database=multipartIdentifier)? wildWhere?
        sortClause? limitClause?                                                    #showExport
    | SHOW LAST INSERT                                                              #showLastInsert
    | SHOW ((CHAR SET) | CHARSET) wildWhere?                                        #showCharset
    | SHOW DELETE ((FROM | IN) database=multipartIdentifier)?                       #showDelete
    | SHOW CREATE statementScope? FUNCTION functionIdentifier
        LEFT_PAREN functionArguments? RIGHT_PAREN
        ((FROM | IN) database=multipartIdentifier)?                                 #showCreateFunction
    | SHOW FULL? FUNCTIONS
        ((FROM | IN) database=multipartIdentifier)? (LIKE STRING_LITERAL)?          #showFunctions
    | SHOW GLOBAL FULL? FUNCTIONS (LIKE STRING_LITERAL)?                            #showGlobalFunctions
    | SHOW FULL? BUILTIN FUNCTIONS (LIKE STRING_LITERAL)?                           #showBuiltinFunctions
    | SHOW ALL? GRANTS                                                              #showGrants
    | SHOW GRANTS FOR userIdentify                                                  #showGrantsForUser
    | SHOW CREATE USER userIdentify                                                 #showCreateUser
    | SHOW SNAPSHOT ON repo=identifier wildWhere?                                   #showSnapshot
    | SHOW LOAD PROFILE loadIdPath=STRING_LITERAL? limitClause?                     #showLoadProfile
    | SHOW CREATE REPOSITORY FOR identifier                                         #showCreateRepository
    | SHOW VIEW
        (FROM |IN) tableName=multipartIdentifier
        ((FROM | IN) database=identifier)?                                          #showView
    | SHOW PLUGINS                                                                  #showPlugins
    | SHOW STORAGE (VAULT | VAULTS)                                                 #showStorageVault    
    | SHOW REPOSITORIES                                                             #showRepositories
    | SHOW ENCRYPTKEYS ((FROM | IN) database=multipartIdentifier)?
        (LIKE STRING_LITERAL)?                                                      #showEncryptKeys
    | SHOW BRIEF? CREATE TABLE name=multipartIdentifier                             #showCreateTable
    | SHOW FULL? PROCESSLIST                                                        #showProcessList
    | SHOW TEMPORARY? PARTITIONS FROM tableName=multipartIdentifier
        wildWhere? sortClause? limitClause?                                         #showPartitions
    | SHOW BRIEF? RESTORE ((FROM | IN) database=identifier)? wildWhere?             #showRestore
    | SHOW ROLES                                                                    #showRoles
    | SHOW PARTITION partitionId=INTEGER_VALUE                                      #showPartitionId
    | SHOW PRIVILEGES                                                               #showPrivileges
    | SHOW PROC path=STRING_LITERAL                                                 #showProc
    | SHOW FILE ((FROM | IN) database=multipartIdentifier)?                         #showSmallFiles
    | SHOW STORAGE? ENGINES                                                         #showStorageEngines
    | SHOW CREATE CATALOG name=identifier                                           #showCreateCatalog
    | SHOW CATALOG name=identifier                                                  #showCatalog
    | SHOW CATALOGS wildWhere?                                                      #showCatalogs
    | SHOW PROPERTY (FOR user=identifierOrText)? (LIKE STRING_LITERAL)?             #showUserProperties
    | SHOW ALL PROPERTIES (LIKE STRING_LITERAL)?                                    #showAllProperties
    | SHOW COLLATION wildWhere?                                                     #showCollation
    | SHOW ROW POLICY (FOR (userIdentify | (ROLE role=identifier)))?                #showRowPolicy
    | SHOW STORAGE POLICY (USING (FOR policy=identifierOrText)?)?                   #showStoragePolicy   
    | SHOW SQL_BLOCK_RULE (FOR ruleName=identifier)?                                #showSqlBlockRule
    | SHOW CREATE VIEW name=multipartIdentifier                                     #showCreateView
    | SHOW CREATE STORAGE VAULT identifier                                          #showCreateStorageVault
    | SHOW DATA TYPES                                                               #showDataTypes
    | SHOW DATA (ALL)? (FROM tableName=multipartIdentifier)?
        sortClause? propertyClause?                                                 #showData
    | SHOW CREATE MATERIALIZED VIEW mvName=identifier
        ON tableName=multipartIdentifier                                            #showCreateMaterializedView
    | SHOW (WARNINGS | ERRORS) limitClause?                                         #showWarningErrors
    | SHOW COUNT LEFT_PAREN ASTERISK RIGHT_PAREN (WARNINGS | ERRORS)                #showWarningErrorCount
    | SHOW BACKENDS                                                                 #showBackends
    | SHOW STAGES                                                                   #showStages
    | SHOW REPLICA DISTRIBUTION FROM baseTableRef                                   #showReplicaDistribution
    | SHOW RESOURCES wildWhere? sortClause? limitClause?                            #showResources
    | SHOW STREAM? LOAD ((FROM | IN) database=identifier)? wildWhere?
        sortClause? limitClause?                                                    #showLoad
    | SHOW LOAD WARNINGS ((((FROM | IN) database=identifier)?
        wildWhere? limitClause?) | (ON url=STRING_LITERAL))                         #showLoadWarings
    | SHOW FULL? TRIGGERS ((FROM | IN) database=multipartIdentifier)? wildWhere?    #showTriggers
    | SHOW TABLET DIAGNOSIS tabletId=INTEGER_VALUE                                  #showDiagnoseTablet
    | SHOW OPEN TABLES ((FROM | IN) database=multipartIdentifier)? wildWhere?       #showOpenTables
    | SHOW FRONTENDS name=identifier?                                               #showFrontends
    | SHOW DATABASE databaseId=INTEGER_VALUE                                        #showDatabaseId
    | SHOW FULL? (COLUMNS | FIELDS) (FROM | IN) tableName=multipartIdentifier
        ((FROM | IN) database=multipartIdentifier)? wildWhere?          #showColumns    
    | SHOW TABLE tableId=INTEGER_VALUE                                              #showTableId
    | SHOW TRASH (ON backend=STRING_LITERAL)?                                       #showTrash
    | SHOW TYPECAST ((FROM | IN) database=identifier)?                              #showTypeCast
    | SHOW (CLUSTERS | (COMPUTE GROUPS))                                            #showClusters    
    | SHOW statementScope? STATUS                                                   #showStatus
    | SHOW WHITELIST                                                                #showWhitelist
    | SHOW TABLETS BELONG
        tabletIds+=INTEGER_VALUE (COMMA tabletIds+=INTEGER_VALUE)*                  #showTabletsBelong
    | SHOW DATA SKEW FROM baseTableRef                                              #showDataSkew
    | SHOW TABLE CREATION ((FROM | IN) database=multipartIdentifier)?
        (LIKE STRING_LITERAL)?                                                      #showTableCreation
    | SHOW TABLET STORAGE FORMAT VERBOSE?                                           #showTabletStorageFormat
    | SHOW QUERY PROFILE queryIdPath=STRING_LITERAL? limitClause?                   #showQueryProfile
    | SHOW CONVERT_LSC ((FROM | IN) database=multipartIdentifier)?                  #showConvertLsc
    | SHOW FULL? TABLES ((FROM | IN) database=multipartIdentifier)? wildWhere?      #showTables
    | SHOW FULL? VIEWS ((FROM | IN) database=multipartIdentifier)? wildWhere?       #showViews
    | SHOW TABLE STATUS ((FROM | IN) database=multipartIdentifier)? wildWhere?      #showTableStatus
    | SHOW (DATABASES | SCHEMAS) (FROM catalog=identifier)? wildWhere?              #showDatabases
    | SHOW TABLETS FROM tableName=multipartIdentifier partitionSpec?
        wildWhere? sortClause? limitClause?                                         #showTabletsFromTable
    | SHOW CATALOG RECYCLE BIN (WHERE expression)?                                  #showCatalogRecycleBin
    | SHOW TABLET tabletId=INTEGER_VALUE                                            #showTabletId
    | SHOW DICTIONARIES wildWhere?                                                  #showDictionaries
    | SHOW TRANSACTION ((FROM | IN) database=multipartIdentifier)? wildWhere?       #showTransaction
    | SHOW REPLICA STATUS FROM baseTableRef whereClause?                            #showReplicaStatus
    | SHOW WORKLOAD GROUPS (LIKE STRING_LITERAL)?                                   #showWorkloadGroups
    | SHOW COPY ((FROM | IN) database=identifier)?
        whereClause? sortClause? limitClause?                                       #showCopy
    | SHOW QUERY STATS ((FOR database=identifier)
            | (FROM tableName=multipartIdentifier (ALL VERBOSE?)?))?                #showQueryStats
    | SHOW (KEY | KEYS | INDEX | INDEXES)
        (FROM |IN) tableName=multipartIdentifier
        ((FROM | IN) database=multipartIdentifier)?                                 #showIndex
    | SHOW WARM UP JOB wildWhere?                                                   #showWarmUpJob
    | SHOW PYTHON VERSIONS                                                           #showPythonVersions
    | SHOW PYTHON PACKAGES IN STRING_LITERAL                                         #showPythonPackages
    | SHOW STREAMS ((FROM | IN) database=multipartIdentifier)? wildWhere?           #showStreams
    | SHOW CREATE STREAM name=multipartIdentifier                                   #showCreateStream
    ;

syncLoadStatement
    : SYNC                                                                          #sync
    ;

createLoadStatement
    : createRoutineLoad                                                             #createRoutineLoadAlias
    ;

loadDmlStatement
    : LOAD mysqlDataDesc
        (PROPERTIES LEFT_PAREN properties=propertyItemList RIGHT_PAREN)?
        (commentSpec)?                                                              #mysqlLoad
    ;

pauseLoadStatement
    : PAUSE ROUTINE LOAD FOR label=multipartIdentifier                              #pauseRoutineLoad
    | PAUSE ALL ROUTINE LOAD                                                        #pauseAllRoutineLoad
    ;

resumeLoadStatement
    : RESUME ROUTINE LOAD FOR label=multipartIdentifier                             #resumeRoutineLoad
    | RESUME ALL ROUTINE LOAD                                                       #resumeAllRoutineLoad
    ;

stopLoadStatement
    : STOP ROUTINE LOAD FOR label=multipartIdentifier                               #stopRoutineLoad
    ;

showLoadStatement
    : SHOW CREATE LOAD FOR label=multipartIdentifier                                #showCreateLoad
    | SHOW ALL? CREATE ROUTINE LOAD FOR label=multipartIdentifier                   #showCreateRoutineLoad
    | SHOW ALL? ROUTINE LOAD ((FOR label=multipartIdentifier) | (LIKE STRING_LITERAL)?)         #showRoutineLoad
    | SHOW ROUTINE LOAD TASK ((FOR label=multipartIdentifier)
        | (((FROM | IN) database=identifier)? wildWhere?))                           #showRoutineLoadTask
    | SHOW INVERTED INDEX ANALYZER                                                  #showIndexAnalyzer
    | SHOW INVERTED INDEX TOKENIZER                                                 #showIndexTokenizer
    | SHOW INVERTED INDEX TOKEN_FILTER                                              #showIndexTokenFilter
    | SHOW INVERTED INDEX CHAR_FILTER                                               #showIndexCharFilter
    | SHOW INVERTED INDEX NORMALIZER                                                #showIndexNormalizer
    ;

killStatement
    : KILL (CONNECTION)? INTEGER_VALUE                                              #killConnection
    | KILL QUERY (INTEGER_VALUE | STRING_LITERAL)                                   #killQuery
    ;

otherStatement
    : HELP mark=identifierOrText                                                    #help
    | UNLOCK TABLES                                                                 #unlockTables
    | INSTALL PLUGIN FROM source=identifierOrText properties=propertyClause?        #installPlugin
    | UNINSTALL PLUGIN name=identifierOrText                                        #uninstallPlugin
    | LOCK TABLES (lockTable (COMMA lockTable)*)?                                   #lockTables
    | RESTORE SNAPSHOT label=multipartIdentifier FROM repo=identifier
        ((ON | EXCLUDE) LEFT_PAREN baseTableRef (COMMA baseTableRef)* RIGHT_PAREN)?
        properties=propertyClause?                                                  #restore
    | WARM UP (CLUSTER | COMPUTE GROUP) destination=identifier WITH
        ((CLUSTER | COMPUTE GROUP) source=identifier |
            (warmUpItem (AND warmUpItem)*)) FORCE?
            onTablesClause?
            properties=propertyClause?                                              #warmUpCluster
    | explain? WARM UP SELECT namedExpressionSeq
      FROM warmUpSingleTableRef whereClause?                                        #warmUpSelect
    | BACKUP SNAPSHOT label=multipartIdentifier TO repo=identifier
        ((ON | EXCLUDE) LEFT_PAREN baseTableRef (COMMA baseTableRef)* RIGHT_PAREN)?
        properties=propertyClause?                                                  #backup
    | START TRANSACTION (WITH CONSISTENT SNAPSHOT)?                                 #unsupportedStartTransaction
    ;

onTablesClause
    : ON TABLES LEFT_PAREN onTablesFilterRule (COMMA onTablesFilterRule)* RIGHT_PAREN
    ;

onTablesFilterRule
    : (INCLUDE | EXCLUDE) STRING_LITERAL
    ;

warmUpItem
    : TABLE tableName=multipartIdentifier (PARTITION partitionName=identifier)?
    ;

warmUpSingleTableRef
    : multipartIdentifier tableAlias
    ;

lockTable
    : name=multipartIdentifier (AS alias=identifierOrText)?
        (READ (LOCAL)? | (LOW_PRIORITY)? WRITE)
    ;

createRoutineLoad
    : CREATE ROUTINE LOAD label=multipartIdentifier (ON table=identifier)?
              (WITH (APPEND | DELETE | MERGE))?
              (loadProperty (COMMA loadProperty)*)? propertyClause? FROM type=identifier
              LEFT_PAREN customProperties=propertyItemList RIGHT_PAREN
              commentSpec?
    ;

loadProperty
    : COLUMNS TERMINATED BY STRING_LITERAL                                          #separator
    | importColumnsStatement                                                        #importColumns
    | importPrecedingFilterStatement                                                #importPrecedingFilter
    | importWhereStatement                                                          #importWhere
    | importDeleteOnStatement                                                       #importDeleteOn
    | importSequenceStatement                                                       #importSequence
    | partitionSpec                                                                 #importPartitions
    ;

importSequenceStatement
    : ORDER BY identifier
    ;

importDeleteOnStatement
    : DELETE ON booleanExpression
    ;

importWhereStatement
    : WHERE booleanExpression
    ;

importPrecedingFilterStatement
    : PRECEDING FILTER booleanExpression
    ;

importColumnsStatement
    : COLUMNS LEFT_PAREN importColumnDesc (COMMA importColumnDesc)* RIGHT_PAREN
    ;

importColumnDesc
    : name=identifier (EQ booleanExpression)?
    | LEFT_PAREN name=identifier (EQ booleanExpression)? RIGHT_PAREN
    ;

refreshStatement
    : REFRESH CATALOG name=identifier propertyClause?                               #refreshCatalog
    | REFRESH DATABASE name=multipartIdentifier propertyClause?                     #refreshDatabase
    | REFRESH TABLE name=multipartIdentifier                                        #refreshTable
    | REFRESH DICTIONARY name=multipartIdentifier                                   #refreshDictionary
    | REFRESH LDAP (ALL | (FOR user=identifierOrText))?                             #refreshLdap
    ;

cleanStatement
    : CLEAN ALL PROFILE                                                             #cleanAllProfile
    | CLEAN LABEL label=identifier? (FROM | IN) database=identifier                 #cleanLabel
    | CLEAN QUERY STATS ((FOR database=identifier)
        | ((FROM | IN) table=multipartIdentifier))                                  #cleanQueryStats
    | CLEAN ALL QUERY STATS                                                         #cleanAllQueryStats
    ;

cancelStatement
    : CANCEL LOAD ((FROM | IN) database=identifier)? wildWhere?                     #cancelLoad
    | CANCEL EXPORT ((FROM | IN) database=identifier)? wildWhere?                   #cancelExport
    | CANCEL WARM UP JOB wildWhere?                                                 #cancelWarmUpJob
    | CANCEL DECOMMISSION BACKEND hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*                                          #cancelDecommisionBackend
    | CANCEL BACKUP ((FROM | IN) database=identifier)?                              #cancelBackup
    | CANCEL RESTORE ((FROM | IN) database=identifier)?                             #cancelRestore
    | CANCEL BUILD INDEX ON tableName=multipartIdentifier
        (LEFT_PAREN jobIds+=INTEGER_VALUE
            (COMMA jobIds+=INTEGER_VALUE)* RIGHT_PAREN)?                            #cancelBuildIndex
    | CANCEL ALTER TABLE (ROLLUP | (MATERIALIZED VIEW) | COLUMN)
        FROM tableName=multipartIdentifier (LEFT_PAREN jobIds+=INTEGER_VALUE
            (COMMA jobIds+=INTEGER_VALUE)* RIGHT_PAREN)?                            #cancelAlterTable
    ;

adminStatement
    : ADMIN SHOW REPLICA DISTRIBUTION FROM baseTableRef                             #adminShowReplicaDistribution
    | ADMIN REBALANCE DISK (ON LEFT_PAREN backends+=STRING_LITERAL
        (COMMA backends+=STRING_LITERAL)* RIGHT_PAREN)?                             #adminRebalanceDisk
    | ADMIN CANCEL REBALANCE DISK (ON LEFT_PAREN backends+=STRING_LITERAL
        (COMMA backends+=STRING_LITERAL)* RIGHT_PAREN)?                             #adminCancelRebalanceDisk
    | ADMIN DIAGNOSE TABLET tabletId=INTEGER_VALUE                                  #adminDiagnoseTablet
    | ADMIN SHOW REPLICA STATUS FROM baseTableRef (WHERE STATUS EQ|NEQ STRING_LITERAL)?   #adminShowReplicaStatus
    | ADMIN COMPACT TABLE baseTableRef (WHERE TYPE EQ STRING_LITERAL)?              #adminCompactTable
    | ADMIN COMPACT TABLET tabletId=INTEGER_VALUE WHERE TYPE EQ STRING_LITERAL       #adminCompactTablet
    | ADMIN CHECK tabletList properties=propertyClause?                             #adminCheckTablets
    | ADMIN SHOW TABLET STORAGE FORMAT VERBOSE?                                     #adminShowTabletStorageFormat
    | ADMIN SET (FRONTEND | (ALL FRONTENDS)) CONFIG
        (LEFT_PAREN propertyItemList RIGHT_PAREN)? ALL?                             #adminSetFrontendConfig
    | ADMIN CLEAN TRASH
        (ON LEFT_PAREN backends+=STRING_LITERAL
              (COMMA backends+=STRING_LITERAL)* RIGHT_PAREN)?                       #adminCleanTrash
    | ADMIN SET REPLICA VERSION PROPERTIES LEFT_PAREN propertyItemList RIGHT_PAREN  #adminSetReplicaVersion
    | ADMIN SET TABLE name=multipartIdentifier STATUS properties=propertyClause?    #adminSetTableStatus
    | ADMIN SET REPLICA STATUS PROPERTIES LEFT_PAREN propertyItemList RIGHT_PAREN   #adminSetReplicaStatus
    | ADMIN REPAIR TABLE baseTableRef                                               #adminRepairTable
    | ADMIN CANCEL REPAIR TABLE baseTableRef                                        #adminCancelRepairTable
    | ADMIN COPY TABLET tabletId=INTEGER_VALUE properties=propertyClause?           #adminCopyTablet
    | ADMIN SET ENCRYPTION ROOT KEY PROPERTIES LEFT_PAREN propertyItemList RIGHT_PAREN   #adminSetEncryptionRootKey
    | ADMIN SET TABLE name=multipartIdentifier
        PARTITION VERSION properties=propertyClause?                                #adminSetPartitionVersion
    | ADMIN CREATE CLUSTER SNAPSHOT propertyClause?                                 #adminCreateClusterSnapshot
    | ADMIN SET AUTO CLUSTER SNAPSHOT propertyClause?                               #adminSetAutoClusterSnapshot
    | ADMIN DROP CLUSTER SNAPSHOT WHERE (key=identifier) EQ (value=STRING_LITERAL)  #adminDropClusterSnapshot
    | ADMIN SET CLUSTER SNAPSHOT FEATURE (ON | OFF)                                 #adminSetClusterSnapshotFeatureSwitch
    | ADMIN ROTATE TDE ROOT KEY properties=propertyClause?                          #adminRotateTdeRootKey
    ;

roleMappingRuleClause
    : RULE LEFT_PAREN
        USING CEL condition=STRING_LITERAL
        GRANT ROLE grantedRoles+=identifierOrText (COMMA grantedRoles+=identifierOrText)*
      RIGHT_PAREN
    ;

recoverStatement
    : RECOVER DATABASE name=identifier id=INTEGER_VALUE? (AS alias=identifier)?     #recoverDatabase
    | RECOVER TABLE name=multipartIdentifier
        id=INTEGER_VALUE? (AS alias=identifier)?                                    #recoverTable
    | RECOVER PARTITION name=identifier id=INTEGER_VALUE? (AS alias=identifier)?
        FROM tableName=multipartIdentifier                                          #recoverPartition
    ;

baseTableRef
    : multipartIdentifier optScanParams? tableSnapshot? specifiedPartition?
        tabletList? tableAlias sample? relationHint?
    ;

wildWhere
    : LIKE STRING_LITERAL
    | WHERE expression
    ;

transactionStatement
    : BEGIN (WITH LABEL identifier?)?                                               #transactionBegin
    | COMMIT WORK? (AND NO? CHAIN)? (NO? RELEASE)?                                  #transcationCommit
    | ROLLBACK WORK? (AND NO? CHAIN)? (NO? RELEASE)?                                #transactionRollback
    ;

grantRevokeStatement
    : GRANT privilegeList ON multipartIdentifierOrAsterisk
        TO (userIdentify | ROLE identifierOrText)                                           #grantTablePrivilege
    | GRANT privilegeList ON
        (RESOURCE | CLUSTER | COMPUTE GROUP | STAGE | STORAGE VAULT | WORKLOAD GROUP)
        identifierOrTextOrAsterisk TO (userIdentify | ROLE identifierOrText)                #grantResourcePrivilege
    | GRANT roles+=identifierOrText (COMMA roles+=identifierOrText)* TO userIdentify        #grantRole
    | REVOKE roles+=identifierOrText (COMMA roles+=identifierOrText)* FROM userIdentify     #revokeRole
    | REVOKE privilegeList ON
        (RESOURCE | CLUSTER | COMPUTE GROUP | STAGE | STORAGE VAULT | WORKLOAD GROUP)
        identifierOrTextOrAsterisk FROM (userIdentify | ROLE identifierOrText)              #revokeResourcePrivilege
    | REVOKE privilegeList ON multipartIdentifierOrAsterisk
        FROM (userIdentify | ROLE identifierOrText)                                         #revokeTablePrivilege
    ;

privilege
    : name=identifier columns=identifierList?
    | ALL
    ;

privilegeList
    : privilege (COMMA privilege)*
    ;

alterSystemClause
    : ADD BACKEND hostPorts+=STRING_LITERAL (COMMA hostPorts+=STRING_LITERAL)*
        properties=propertyClause?                                                  #addBackendClause
    | (DROP | DROPP) BACKEND hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*                                          #dropBackendClause
    | DECOMMISSION BACKEND hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*                                          #decommissionBackendClause
    | ADD OBSERVER hostPort=STRING_LITERAL                                          #addObserverClause
    | DROP OBSERVER hostPort=STRING_LITERAL                                         #dropObserverClause
    | ADD FOLLOWER hostPort=STRING_LITERAL                                          #addFollowerClause
    | DROP FOLLOWER hostPort=STRING_LITERAL                                         #dropFollowerClause
    | ADD BROKER name=identifierOrText hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*                                          #addBrokerClause
    | DROP BROKER name=identifierOrText hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*                                          #dropBrokerClause
    | DROP ALL BROKER name=identifierOrText                                         #dropAllBrokerClause
    | SET LOAD ERRORS HUB properties=propertyClause?                                #alterLoadErrorUrlClause
    | MODIFY BACKEND hostPorts+=STRING_LITERAL
        (COMMA hostPorts+=STRING_LITERAL)*
        SET LEFT_PAREN propertyItemList RIGHT_PAREN                                 #modifyBackendClause
    | MODIFY (FRONTEND | BACKEND) hostPort=STRING_LITERAL
        HOSTNAME hostName=STRING_LITERAL                                            #modifyFrontendOrBackendHostNameClause
    ;

dropRollupClause
    : rollupName=identifier properties=propertyClause?
    ;

addRollupClause
    : rollupName=identifier columns=identifierList
        (DUPLICATE KEY dupKeys=identifierList)? fromRollup?
        properties=propertyClause?
    ;

alterTableClause
    : ADD COLUMN columnDefWithPath columnPosition? toRollup? properties=propertyClause? #addColumnClause
    | ADD COLUMN LEFT_PAREN columnDefs RIGHT_PAREN
        toRollup? properties=propertyClause?                                        #addColumnsClause
    | DROP COLUMN name=qualifiedName fromRollup? properties=propertyClause?         #dropColumnClause
    | MODIFY COLUMN columnDefWithPath columnPosition? fromRollup?
    properties=propertyClause?                                                      #modifyColumnClause
    | ORDER BY identifierList fromRollup? properties=propertyClause?                #reorderColumnsClause
    | ADD TEMPORARY? partitionDef
        (DISTRIBUTED BY (HASH hashKeys=identifierList | RANDOM)
            (BUCKETS (INTEGER_VALUE | autoBucket=AUTO))?)?
        properties=propertyClause?                                                  #addPartitionClause
    | DROP TEMPORARY? PARTITION (IF EXISTS)? partitionName=identifier FORCE?
        (FROM INDEX indexName=identifier)?                                          #dropPartitionClause
    | MODIFY TEMPORARY? PARTITION
        (partitionName=identifier | partitionNames=identifierList
            | LEFT_PAREN ASTERISK RIGHT_PAREN)
        SET LEFT_PAREN partitionProperties=propertyItemList RIGHT_PAREN             #modifyPartitionClause
    | REPLACE partitions=partitionSpec? WITH tempPartitions=partitionSpec?
        FORCE? properties=propertyClause?                                           #replacePartitionClause
    | REPLACE WITH TABLE name=identifier properties=propertyClause?  FORCE?         #replaceTableClause
    | RENAME newName=identifier                                                     #renameClause
    | RENAME ROLLUP name=identifier newName=identifier                              #renameRollupClause
    | RENAME PARTITION name=identifier newName=identifier                           #renamePartitionClause
    | RENAME COLUMN name=qualifiedName TO? newName=identifier                       #renameColumnClause
    | ADD indexDef                                                                  #addIndexClause
    | DROP INDEX (IF EXISTS)? name=identifier partitionSpec?                          #dropIndexClause
    | ENABLE FEATURE name=STRING_LITERAL (WITH properties=propertyClause)?          #enableFeatureClause
    | MODIFY DISTRIBUTION (DISTRIBUTED BY (HASH hashKeys=identifierList | RANDOM)
        (BUCKETS (INTEGER_VALUE | autoBucket=AUTO))?)?                              #modifyDistributionClause
    | MODIFY COMMENT comment=STRING_LITERAL                                         #modifyTableCommentClause
    | MODIFY COLUMN name=qualifiedName COMMENT comment=STRING_LITERAL               #modifyColumnCommentClause
    | ADD TEMPORARY? PARTITIONS
        FROM from=partitionValueList TO to=partitionValueList
        INTERVAL INTEGER_VALUE unit=identifier? properties=propertyClause?          #alterMultiPartitionClause
    | createOrReplaceTagClause                                                      #createOrReplaceTagClauses
    | createOrReplaceBranchClause                                                   #createOrReplaceBranchClauses
    | dropBranchClause                                                              #dropBranchClauses
    | dropTagClause                                                                 #dropTagClauses
    | ADD PARTITION KEY partitionTransform (AS partitionFieldName=identifier)?      #addPartitionFieldClause
    | DROP PARTITION KEY (partitionFieldName=identifier | partitionTransform)       #dropPartitionFieldClause
    | REPLACE PARTITION KEY
        (oldPartitionFieldName=identifier | oldPartitionTransform=partitionTransform)
        WITH newPartitionTransform=partitionTransform (AS newPartitionFieldName=identifier)?
                                                                                    #replacePartitionFieldClause
    ;

createOrReplaceTagClause
    : CREATE TAG (IF NOT EXISTS)? name=identifier ops=tagOptions
    | (CREATE OR)? REPLACE TAG name=identifier ops=tagOptions
    ;

createOrReplaceBranchClause
    : CREATE BRANCH (IF NOT EXISTS)? name=identifier ops=branchOptions
    | (CREATE OR)? REPLACE BRANCH name=identifier ops=branchOptions
    ;

tagOptions
    : (AS OF VERSION version=INTEGER_VALUE)? (retainTime)?
    ;

branchOptions
    : (AS OF VERSION version=INTEGER_VALUE)? (retainTime)? (retentionSnapshot)?
    ;

retainTime
    : RETAIN timeValueWithUnit
    ;

retentionSnapshot
    : WITH SNAPSHOT RETENTION minSnapshotsToKeep
    | WITH SNAPSHOT RETENTION timeValueWithUnit
    | WITH SNAPSHOT RETENTION minSnapshotsToKeep timeValueWithUnit
    ;

minSnapshotsToKeep
    : value=INTEGER_VALUE SNAPSHOTS
    ;

timeValueWithUnit
    : timeValue=INTEGER_VALUE  timeUnit=(DAYS | HOURS | MINUTES)
    ;

dropBranchClause
    : DROP BRANCH (IF EXISTS)? name=identifier
    ;

dropTagClause
    : DROP TAG (IF EXISTS)? name=identifier
    ;

partitionTransform
    : identifier LEFT_PAREN INTEGER_VALUE COMMA identifier RIGHT_PAREN  #partitionTransformWithArgs
    | identifier LEFT_PAREN identifier RIGHT_PAREN                      #partitionTransformWithColumn
    | identifier                                                        #partitionTransformIdentity
    ;

columnPosition
    : FIRST
    | AFTER position=identifier
    ;

toRollup
    : (TO | IN) rollup=identifier
    ;

fromRollup
    : FROM rollup=identifier
    ;

showStatsStatement
    : SHOW AUTO? ANALYZE (jobId=INTEGER_VALUE | tableName=multipartIdentifier)?
        (WHERE (stateKey=identifier) EQ (stateValue=STRING_LITERAL))?           #showAnalyze
    | SHOW QUEUED ANALYZE JOBS tableName=multipartIdentifier?
        (WHERE (stateKey=identifier) EQ (stateValue=STRING_LITERAL))?           #showQueuedAnalyzeJobs
    | SHOW COLUMN HISTOGRAM tableName=multipartIdentifier
        columnList=identifierList                                               #showColumnHistogramStats
    | SHOW COLUMN CACHED? STATS tableName=multipartIdentifier
        columnList=identifierList? partitionSpec?                               #showColumnStats
    | SHOW ANALYZE TASK STATUS jobId=INTEGER_VALUE                              #showAnalyzeTask
    | SHOW INDEX STATS tableName=multipartIdentifier indexId=identifier         #showIndexStats
    | SHOW TABLE STATS tableName=multipartIdentifier
        partitionSpec? columnList=identifierList?                               #showTableStats
    | SHOW TABLE STATS tableId=INTEGER_VALUE                                    #showTableStats
    ;

analyzeStatsStatement
    : ANALYZE DATABASE name=multipartIdentifier
        (WITH analyzeProperties)* propertyClause?                               #analyzeDatabase
    | ANALYZE TABLE name=multipartIdentifier partitionSpec?
        columns=identifierList? (WITH analyzeProperties)* propertyClause?       #analyzeTable
    ;

alterStatsStatement
    : ALTER TABLE name=multipartIdentifier SET STATS
        LEFT_PAREN propertyItemList RIGHT_PAREN partitionSpec?                  #alterTableStats
    | ALTER TABLE name=multipartIdentifier (INDEX indexName=identifier)?
        MODIFY COLUMN columnName=identifier
        SET STATS LEFT_PAREN propertyItemList RIGHT_PAREN partitionSpec?        #alterColumnStats
    ;

dropStatsStatement
    : DROP STATS tableName=multipartIdentifier
        columns=identifierList? partitionSpec?                                  #dropStats
    | DROP CACHED STATS tableName=multipartIdentifier                           #dropCachedStats
    | DROP EXPIRED STATS                                                        #dropExpiredStats
    | DROP ANALYZE JOB INTEGER_VALUE                                            #dropAnalyzeJob
    ;

killStatsStatement
    : KILL ANALYZE jobId=INTEGER_VALUE                                          #killAnalyzeJob
    ;

analyzeProperties
    : SYNC
    | INCREMENTAL
    | FULL
    | SQL
    | HISTOGRAM
    | (HOT VALUE)
    | (SAMPLE ((ROWS rows=INTEGER_VALUE) | (PERCENT percent=INTEGER_VALUE)) )
    | (BUCKETS bucket=INTEGER_VALUE)
    | (PERIOD periodInSecond=INTEGER_VALUE)
    | (CRON crontabExpr=STRING_LITERAL)
    ;

workloadPolicyActions
    : workloadPolicyAction (COMMA workloadPolicyAction)*
    ;

workloadPolicyAction
    : identifier (STRING_LITERAL)?
    ;

workloadPolicyConditions
    : workloadPolicyCondition (COMMA workloadPolicyCondition)*
    ;

workloadPolicyCondition
    : metricName=identifier comparisonOperator (number | STRING_LITERAL)
    ;

storageBackend
    : (BROKER | S3 | HDFS | LOCAL) brokerName=identifier?
        ON LOCATION STRING_LITERAL properties=propertyClause?
    ;

passwordOption
    : (PASSWORD_HISTORY (historyDefault=DEFAULT | historyValue=INTEGER_VALUE))?
        (PASSWORD_EXPIRE (expireDefault=DEFAULT | expireNever=NEVER
            | INTERVAL expireValue=INTEGER_VALUE expireTimeUnit=(DAY | HOUR | SECOND)))?
        (PASSWORD_REUSE INTERVAL (reuseDefault=DEFAULT | reuseValue=INTEGER_VALUE DAY))?
        (FAILED_LOGIN_ATTEMPTS attemptsValue=INTEGER_VALUE)?
        (PASSWORD_LOCK_TIME (lockUnbounded=UNBOUNDED
            | lockValue=INTEGER_VALUE lockTimeUint=(DAY | HOUR | SECOND)))?
        (ACCOUNT_LOCK | ACCOUNT_UNLOCK)?
    ;

requireClause
    : REQUIRE (NONE | tlsOption (AND? tlsOption)*)
    ;

tlsOption
    : SAN STRING_LITERAL
    | ISSUER STRING_LITERAL
    | CIPHER STRING_LITERAL
    | SUBJECT STRING_LITERAL
    ;

functionArguments
    : DOTDOTDOT
    | dataTypeList
    | dataTypeList COMMA DOTDOTDOT
    ;

dataTypeList
    : dataType (COMMA dataType)*
    ;

setStatement
    : SET (optionWithType | optionWithoutType)
        (COMMA (optionWithType | optionWithoutType))*                   #setOptions
    | SET identifier AS DEFAULT STORAGE VAULT                           #setDefaultStorageVault
    | SET PROPERTY (FOR user=identifierOrText)? propertyItemList        #setUserProperties
    | SET statementScope? TRANSACTION
        ( transactionAccessMode
        | isolationLevel
        | transactionAccessMode COMMA isolationLevel
        | isolationLevel COMMA transactionAccessMode)                   #setTransaction
    ;

optionWithType
    : statementScope identifier EQ (expression | DEFAULT | ON | ALL)    #setVariableWithType
    ;

optionWithoutType
    : NAMES EQ expression                                               #setNames
    | (CHAR SET | CHARSET) (charsetName=identifierOrText | DEFAULT)     #setCharset
    | NAMES (charsetName=identifierOrText | DEFAULT)
        (COLLATE collateName=identifierOrText | DEFAULT)?               #setCollate
    | PASSWORD (FOR userIdentify)? EQ (pwd=STRING_LITERAL
        | (isPlain=PASSWORD LEFT_PAREN pwd=STRING_LITERAL RIGHT_PAREN))
        (retainCurrent=RETAIN CURRENT PASSWORD)?                        #setPassword
    | LDAP_ADMIN_PASSWORD EQ (pwd=STRING_LITERAL
        | (PASSWORD LEFT_PAREN pwd=STRING_LITERAL RIGHT_PAREN))         #setLdapAdminPassword
    | variable                                                          #setVariableWithoutType
    ;

variable
    : (DOUBLEATSIGN (statementScope DOT)?)? identifier EQ
        (expression | DEFAULT | ON | ALL)                               #setSystemVariable
    | ATSIGN identifier EQ expression                                   #setUserVariable
    ;

transactionAccessMode
    : READ (ONLY | WRITE)
    ;

isolationLevel
    : ISOLATION LEVEL ((READ UNCOMMITTED) | (READ COMMITTED) | (REPEATABLE READ) | (SERIALIZABLE))
    ;

unsetStatement
    : UNSET statementScope? VARIABLE (ALL | identifier)
    | UNSET DEFAULT STORAGE VAULT
    ;

useStatement
     : SWITCH catalog=identifier                                                        #switchCatalog
     | USE (catalog=identifier DOT)? database=identifier                                #useDatabase
     | USE ((catalog=identifier DOT)? database=identifier)? ATSIGN cluster=identifier   #useCloudCluster
    ;

stageAndPattern
    : ATSIGN (stage=identifier | TILDE)
        (LEFT_PAREN pattern=STRING_LITERAL RIGHT_PAREN)?
    ;

describeStatement
    : explainCommand FUNCTION tvfName=identifier LEFT_PAREN
        (properties=propertyItemList)? RIGHT_PAREN tableAlias   #describeTableValuedFunction
    | explainCommand multipartIdentifier ALL                    #describeTableAll
    | explainCommand multipartIdentifier specifiedPartition?    #describeTable
    | explainCommand DICTIONARY multipartIdentifier             #describeDictionary
    ;

constraint
    : PRIMARY KEY slots=identifierList
    | UNIQUE slots=identifierList
    | FOREIGN KEY slots=identifierList
        REFERENCES referenceTable=multipartIdentifier
        referencedSlots=identifierList
    ;

partitionSpec
    : TEMPORARY? (PARTITION | PARTITIONS) partitions=identifierList
    | TEMPORARY? PARTITION partition=errorCapturingIdentifier
	| (PARTITION | PARTITIONS) LEFT_PAREN ASTERISK RIGHT_PAREN // for auto detect partition in overwriting
	| PARTITION LEFT_PAREN partitionKeyValue (COMMA partitionKeyValue)* RIGHT_PAREN // static partition: PARTITION (col1='val1', col2='val2')
	// | PARTITIONS WITH RECENT
    ;

partitionKeyValue
    : identifier EQ expression  // col='value' or col=123
    ;

partitionTable
    : ((autoPartition=AUTO)? PARTITION BY (RANGE | LIST)? partitionList=identityOrFunctionList
       (LEFT_PAREN (partitions=partitionsDef)? RIGHT_PAREN))
    ;

identityOrFunctionList
    : LEFT_PAREN identityOrFunction (COMMA partitions+=identityOrFunction)* RIGHT_PAREN
    ;

identityOrFunction
    : (identifier | functionCallExpression)
    ;

dataDesc
    : ((WITH)? mergeType)? DATA INFILE LEFT_PAREN filePaths+=STRING_LITERAL (COMMA filePaths+=STRING_LITERAL)* RIGHT_PAREN
        (negative=NEGATIVE)?
        INTO TABLE targetTableName=identifier
        (partitionSpec)?
        (COLUMNS TERMINATED BY comma=STRING_LITERAL)?
        (LINES TERMINATED BY separator=STRING_LITERAL)?
        (FORMAT AS format=identifierOrText)?
        (COMPRESS_TYPE AS compressType=identifierOrText)?
        (columns=identifierList)?
        (columnsFromPath=colFromPath)?
        (columnMapping=colMappingList)?
        (preFilter=preFilterClause)?
        (where=whereClause)?
        (deleteOn=deleteOnClause)?
        (sequenceColumn=sequenceColClause)?
        (propertyClause)?
    | ((WITH)? mergeType)? DATA FROM TABLE sourceTableName=identifier
        (negative=NEGATIVE)?
        INTO TABLE targetTableName=identifier
        (PARTITION partition=identifierList)?
        (columnMapping=colMappingList)?
        (where=whereClause)?
        (deleteOn=deleteOnClause)?
        (propertyClause)?
    ;

// -----------------Command accessories-----------------
statementScope
    : (GLOBAL | SESSION | LOCAL)
    ;
    
buildMode
    : BUILD (IMMEDIATE | DEFERRED)
    ;

refreshTrigger
    : ON MANUAL
    | ON SCHEDULE refreshSchedule
    | ON COMMIT
    ;

refreshSchedule
    : EVERY INTEGER_VALUE refreshUnit = identifier (STARTS STRING_LITERAL)?
    ;

refreshPolicy
    : refreshMethod refreshFallback?
    ;

explainRefreshPolicy
    : INCREMENTAL (WITH ALL STREAMS)?
    | COMPLETE
    ;

refreshFallback
    : FALLBACK
    ;

refreshMethod
    : COMPLETE | AUTO | INCREMENTAL | PARTITIONS
    ;

mvPartition
    : partitionKey = identifier
    | partitionExpr = functionCallExpression
    ;

identifierOrText
    : identifier
    | STRING_LITERAL
    ;

identifierOrTextOrAsterisk
    : identifier
    | STRING_LITERAL
    | ASTERISK
    ;

multipartIdentifierOrAsterisk
    : parts+=identifierOrAsterisk (DOT parts+=identifierOrAsterisk)*
    ;

identifierOrAsterisk
    : identifierOrText
    | ASTERISK
    ;

userIdentify
    : user=identifierOrText (ATSIGN (host=identifierOrText
        | LEFT_PAREN host=identifierOrText RIGHT_PAREN))?
    ;

grantUserIdentify
    : userIdentify (IDENTIFIED (BY PASSWORD? pwd=STRING_LITERAL
        | WITH AUTHENTICATION INTEGRATION integration=identifier (AS identity=STRING_LITERAL)?))?
    ;

explain
    : explainCommand planType?
          level=(VERBOSE | TREE | GRAPH | PLAN | DUMP)?
          PROCESS?
    ;

explainCommand
    : EXPLAIN
    | DESC
    | DESCRIBE
    ;

planType
    : PARSED
    | ANALYZED
    | REWRITTEN | LOGICAL  // same type
    | OPTIMIZED | PHYSICAL   // same type
    | SHAPE
    | MEMO
    | DISTRIBUTED
    | ALL // default type
    ;

mergeType
    : APPEND
    | DELETE
    | MERGE
    ;

preFilterClause
    : PRECEDING FILTER expression
    ;

deleteOnClause
    : DELETE ON expression
    ;

sequenceColClause
    : ORDER BY identifier
    ;

colFromPath
    : COLUMNS FROM PATH AS identifierList
    ;

colMappingList
    : SET LEFT_PAREN mappingSet+=mappingExpr (COMMA mappingSet+=mappingExpr)* RIGHT_PAREN
    ;

mappingExpr
    : (mappingCol=identifier EQ expression)
    ;

withRemoteStorageSystem
    : resourceDesc
    | WITH S3 LEFT_PAREN
        brokerProperties=propertyItemList
        RIGHT_PAREN
    | WITH HDFS LEFT_PAREN
        brokerProperties=propertyItemList
        RIGHT_PAREN
    | WITH LOCAL LEFT_PAREN
        brokerProperties=propertyItemList
        RIGHT_PAREN
    | WITH BROKER brokerName=identifierOrText
        (LEFT_PAREN
        brokerProperties=propertyItemList
        RIGHT_PAREN)?
    ;

resourceDesc
    : WITH RESOURCE resourceName=identifierOrText (LEFT_PAREN propertyItemList RIGHT_PAREN)?
    ;

mysqlDataDesc
    : DATA LOCAL?
        INFILE filePath=STRING_LITERAL
        INTO TABLE tableName=multipartIdentifier
        (PARTITION partition=identifierList)?
        (COLUMNS TERMINATED BY comma=STRING_LITERAL)?
        (LINES TERMINATED BY separator=STRING_LITERAL)?
        (skipLines)?
        (columns=identifierList)?
        (colMappingList)?
        (propertyClause)?
    ;

skipLines : IGNORE lines=INTEGER_VALUE LINES | IGNORE lines=INTEGER_VALUE ROWS ;

//  -----------------Query-----------------
// add queryOrganization for parse (q1) union (q2) union (q3) order by keys, otherwise 'order' will be recognized to be
// identifier.

outFileClause
    : INTO OUTFILE filePath=constant
        (FORMAT AS format=identifier)?
        (propertyClause)?
    ;

query
    : cte? queryTerm organization=queryOrganization?
    ;

queryTerm
    : queryPrimary                                                         #queryTermDefault
    | left=queryTerm operator=INTERSECT setQuantifier? right=queryTerm     #setOperation
    | left=queryTerm operator=(UNION | EXCEPT | MINUS)
      setQuantifier? right=queryTerm                                       #setOperation
    ;

setQuantifier
    : DISTINCT
    | ALL
    ;

queryPrimary
    : querySpecification                                                   #queryPrimaryDefault
    | LEFT_PAREN query RIGHT_PAREN                                         #subquery
    | inlineTable                                                          #valuesTable
    ;

querySpecification
    : selectClause
      fromClause?
      whereClause?
      aggClause?
      havingClause?
      qualifyClause?
      ({!ansiSQLSyntax}? organization=queryOrganization
      | {ansiSQLSyntax || !isQueryOrganizationStart()}?)                 #regularQuerySpecification
    ;

cte
    : WITH RECURSIVE? aliasQuery (COMMA aliasQuery)*
    ;

aliasQuery
    : identifier columnAliases? AS LEFT_PAREN query RIGHT_PAREN
    ;

columnAliases
    : LEFT_PAREN identifier (COMMA identifier)* RIGHT_PAREN
    ;

selectClause
    : SELECT (DISTINCT|ALL)? selectColumnClause
    ;

selectColumnClause
    : namedExpressionSeq
    ;

whereClause
    : WHERE booleanExpression
    ;

fromClause
    : FROM DUAL          #fromDual
    | FROM relations     #fromRelations
    ;

relations
    : relation (COMMA relation)*
    ;

relation
    : relationPrimary joinRelation*
    ;

joinRelation
    : (joinType) JOIN distributeType? right=relationPrimary matchCondition? markJoinSpec* joinCriteria?
    ;

matchCondition
    : MATCH_CONDITION LEFT_PAREN valueExpression RIGHT_PAREN
    ;

// MARK join specifiers: MARK_CONDITION(<equality conjuncts>) and MARK_SLOT <name>.
// MARK_CONDITION may be empty (then the mark is the plain semi/anti match); when
// present every conjunct must be an equality. MARK_SLOT names the output mark slot,
// a three-valued boolean column (true / false / null). Both are only valid on a
// SEMI/ANTI MARK join or a CROSS MARK join (a mark with no hash/other/mark conjunct
// at all - the folded uncorrelated EXISTS boolean output); validated in the parser
// builder.
markJoinSpec
    : markJoinCondition
    | markJoinSlot
    ;

markJoinCondition
    : MARK_CONDITION LEFT_PAREN booleanExpression RIGHT_PAREN
    ;

markJoinSlot
    : MARK_SLOT identifier
    ;

// Just like `opt_plan_hints` in legacy CUP parser.
distributeType
    : LEFT_BRACKET identifier skewHint? RIGHT_BRACKET
    | HINT_START identifier skewHint? HINT_END
    ;

skewHint
    :  LEFT_BRACKET identifier LEFT_PAREN qualifiedName constantList RIGHT_PAREN RIGHT_BRACKET
    ;

constantList
    : LEFT_PAREN values+=constant (COMMA values+=constant)* RIGHT_PAREN
    ;

relationHint
    : LEFT_BRACKET identifier (COMMA identifier)* RIGHT_BRACKET       #bracketRelationHint
    | HINT_START identifier (COMMA identifier)* HINT_END              #commentRelationHint
    ;

expressionWithOrder
    :  expression ordering = (ASC | DESC)?
    ;

aggClause
    : GROUP BY groupingElement
    ;

groupingElement
    : ROLLUP LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN
    | CUBE LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN
    | GROUPING SETS LEFT_PAREN groupingSet (COMMA groupingSet)* RIGHT_PAREN
    | expressionWithOrder (COMMA expressionWithOrder)* (WITH ROLLUP)?
    ;

groupingSet
    : LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN
    ;

havingClause
    : HAVING booleanExpression
    ;

qualifyClause
    : QUALIFY booleanExpression
    ;

selectHint: hintStatements+=hintStatement (COMMA? hintStatements+=hintStatement)* HINT_END;

hintStatement
    : hintName (LEFT_PAREN parameters+=hintAssignment (COMMA? parameters+=hintAssignment)* RIGHT_PAREN)?
    | (USE_MV | NO_USE_MV) (LEFT_PAREN tableList+=multipartIdentifier (COMMA tableList+=multipartIdentifier)* RIGHT_PAREN)?
    ;

hintName
    : identifier
    | LEADING
    ;

hintAssignment
    : key=identifierOrText skew=skewHint? (EQ (constantValue=constant | identifierValue=identifier))?
    | constant
    ;

updateAssignment
    : col=multipartIdentifier EQ (expression | DEFAULT)
    ;

updateAssignmentSeq
    : assignments+=updateAssignment (COMMA assignments+=updateAssignment)*
    ;

lateralView
    : LATERAL VIEW functionName=identifier LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN
      tableName=identifier AS columnNames+=identifier (COMMA columnNames+=identifier)*
    ;

unnest:
    LATERAL? UNNEST LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN (
        WITH ORDINALITY
    )? (
        AS? tableName = identifier (
            LEFT_PAREN columnNames += identifier (
                COMMA columnNames += identifier
            )* RIGHT_PAREN
        )?
    )?;

queryOrganization
    : sortClause (limitClause | {_input.LA(1) != LIMIT}?)
    | limitClause
    ;

sortClause
    : ORDER BY sortItem (COMMA sortItem)*
    ;

sortItem
    :  expression ordering = (ASC | DESC)? (NULLS (FIRST | LAST))?
    ;

limitClause
    : LIMIT limit=INTEGER_VALUE
      (OFFSET offset=INTEGER_VALUE
      // Preserve the existing semantic labels for MySQL's LIMIT offset, count form.
      | COMMA commaLimit=INTEGER_VALUE {$ctx.offset = $ctx.limit; $ctx.limit = $ctx.commaLimit;}
      )?
    ;

partitionClause
    : PARTITION BY (LEFT_BRACKET identifier RIGHT_BRACKET)? expression (COMMA expression)*
    ;

joinType
    : INNER?
    | CROSS MARK?
    | LEFT OUTER?
    | RIGHT OUTER?
    | FULL OUTER?
    | LEFT SEMI MARK?
    | RIGHT SEMI MARK?
    | LEFT ANTI MARK?
    | RIGHT ANTI MARK?
    | LEFT NULL_AWARE ANTI
    | ASOF LEFT?
    | ASOF INNER
    ;

joinCriteria
    : ON booleanExpression
    | USING identifierList
    ;

identifierList
    : LEFT_PAREN identifierSeq RIGHT_PAREN
    ;

identifierSeq
    : ident+=errorCapturingIdentifier (COMMA ident+=errorCapturingIdentifier)*
    ;

optScanParams
    : ATSIGN funcName=identifier LEFT_PAREN (mapParams=propertyItemList | listParams=identifierSeq)? RIGHT_PAREN
    ;

relationPrimary
    : multipartIdentifier optScanParams? materializedViewName? tableSnapshot? specifiedPartition?
       tabletList? tableAlias {validateQuotedTableSuffix($multipartIdentifier.stop, $tableAlias.ctx);}
       sample? relationHint? lateralView*
          #tableName
    | ASSERT_ROWS? LEFT_PAREN query RIGHT_PAREN tableAlias lateralView*
           #aliasedQuery
    | tvfName=identifier LEFT_PAREN
      (properties=propertyItemList)?
      RIGHT_PAREN tableAlias                                                               #tableValuedFunction
    | LEFT_PAREN relations RIGHT_PAREN                                                     #relationList
    | unnest                                                                               #unnestFunction
    ;

materializedViewName
    : INDEX indexName=identifier
    ;

propertyClause
    : PROPERTIES LEFT_PAREN fileProperties=propertyItemList RIGHT_PAREN
    ;

propertyKeyClause
    : PROPERTIES LEFT_PAREN keys+=propertyKey (COMMA keys+=propertyKey)* RIGHT_PAREN
    ;

propertyItemList
    : properties+=propertyItem (COMMA properties+=propertyItem)*
    ;

propertyItem
    : key=propertyKey EQ value=propertyValue
    ;

propertyKey : identifier | constant ;

propertyValue : identifier | constant ;

tableAlias
    : (AS? strictIdentifier identifierList?)?
    ;

multipartIdentifier
    : parts+=errorCapturingIdentifier (DOT parts+=errorCapturingIdentifier)*
    ;

// ----------------Create Table Fields----------
simpleColumnDefs
    : cols+=simpleColumnDef (COMMA cols+=simpleColumnDef)*
    ;

simpleColumnDef
    : colName=identifier (COMMENT comment=STRING_LITERAL)?
    ;

columnDefs
    : cols+=columnDef (COMMA cols+=columnDef)*
    ;

columnDef
    : colName=identifier type=dataType
        KEY?
        (aggType=aggTypeDef)?
        ((GENERATED ALWAYS)? AS LEFT_PAREN generatedExpr=expression RIGHT_PAREN)?
        ((NOT)? nullable=NULL)?
        (AUTO_INCREMENT (LEFT_PAREN autoIncInitValue=number RIGHT_PAREN)?)?
        (DEFAULT (nullValue=NULL | SUBTRACT? INTEGER_VALUE | SUBTRACT? DECIMAL_VALUE | PI | E | BITMAP_EMPTY | stringValue=STRING_LITERAL
           | CURRENT_DATE | defaultTimestamp=CURRENT_TIMESTAMP (LEFT_PAREN defaultValuePrecision=number RIGHT_PAREN)?
           | defaultFunction=identifier LEFT_PAREN RIGHT_PAREN))?
        (ON UPDATE CURRENT_TIMESTAMP (LEFT_PAREN onUpdateValuePrecision=number RIGHT_PAREN)?)?
        (COMMENT comment=STRING_LITERAL)?
    ;

columnDefWithPath
    : columnDef
    | colNames+=identifier (DOT colNames+=identifier)+ type=dataType
        KEY?
        (aggType=aggTypeDef)?
        ((GENERATED ALWAYS)? AS LEFT_PAREN generatedExpr=expression RIGHT_PAREN)?
        ((NOT)? nullable=NULL)?
        (AUTO_INCREMENT (LEFT_PAREN autoIncInitValue=number RIGHT_PAREN)?)?
        (COMMENT comment=STRING_LITERAL)?
    ;

indexDefs
    : indexes+=indexDef (COMMA indexes+=indexDef)*
    ;

indexDef
    : INDEX (ifNotExists=IF NOT EXISTS)? indexName=identifier cols=identifierList (USING indexType=(BLOOMFILTER | INVERTED | NGRAM_BF | ANN ))? (PROPERTIES LEFT_PAREN properties=propertyItemList RIGHT_PAREN)? (COMMENT comment=STRING_LITERAL)?
    ;

partitionsDef
    : partitions+=partitionDef (COMMA partitions+=partitionDef)*
    ;

partitionDef
    : (lessThanPartitionDef | fixedPartitionDef | stepPartitionDef | inPartitionDef) (LEFT_PAREN partitionProperties=propertyItemList RIGHT_PAREN)?
    ;

lessThanPartitionDef
    : PARTITION (IF NOT EXISTS)? partitionName=identifier VALUES LESS THAN (MAXVALUE | partitionValueList)
    ;

fixedPartitionDef
    : PARTITION (IF NOT EXISTS)? partitionName=identifier VALUES LEFT_BRACKET lower=partitionValueList COMMA upper=partitionValueList RIGHT_PAREN
    ;

stepPartitionDef
    : FROM from=partitionValueList TO to=partitionValueList INTERVAL unitsAmount=INTEGER_VALUE unit=unitIdentifier?
    ;

inPartitionDef
    : PARTITION (IF NOT EXISTS)? partitionName=identifier ((VALUES IN)? ((LEFT_PAREN partitionValueLists+=partitionValueList
        (COMMA partitionValueLists+=partitionValueList)* RIGHT_PAREN) | constants=partitionValueList))?
    ;

partitionValueList
    : LEFT_PAREN values+=partitionValueDef (COMMA values+=partitionValueDef)* RIGHT_PAREN
    ;

partitionValueDef
    : SUBTRACT? INTEGER_VALUE | STRING_LITERAL | MAXVALUE | NULL
    ;

rollupDefs
    : rollups+=rollupDef (COMMA rollups+=rollupDef)*
    ;

rollupDef
    : rollupName=identifier rollupCols=identifierList (DUPLICATE KEY dupKeys=identifierList)? properties=propertyClause?
    ;

aggTypeDef
    : MAX | MIN | SUM | REPLACE | REPLACE_IF_NOT_NULL | HLL_UNION | BITMAP_UNION | QUANTILE_UNION | GENERIC
    ;

tabletList
    : TABLET LEFT_PAREN tabletIdList+=INTEGER_VALUE (COMMA tabletIdList+=INTEGER_VALUE)*  RIGHT_PAREN
    ;


inlineTable
    : VALUES rowConstructor (COMMA rowConstructor)*
    ;

// -----------------Expression-----------------
namedExpression
    : expression (AS? (identifierOrText))?
    ;

namedExpressionSeq
    : namedExpression (COMMA namedExpression)*
    ;

expression
    : booleanExpression
    ;

funcExpression
    : expression
    | lambdaExpression
    ;

lambdaExpression
    : args+=errorCapturingIdentifier ARROW body=booleanExpression
    | LEFT_PAREN
        args+=errorCapturingIdentifier (COMMA args+=errorCapturingIdentifier)+
      RIGHT_PAREN
        ARROW ({isTupleLambdaBody()}?
            LEFT_PAREN bodyItems+=expression (COMMA bodyItems+=expression)+ RIGHT_PAREN
            | body=booleanExpression)
    ;

booleanExpression
    : LOGICALNOT booleanExpression                                                  #logicalNot
    | EXISTS LEFT_PAREN query RIGHT_PAREN                                           #exist
    | valueExpression predicate?                                                    #predicated
    | NOT booleanExpression                                                         #logicalNot
    | left=booleanExpression operator=(AND | LOGICALAND) right=booleanExpression    #logicalBinary
    | left=booleanExpression operator=XOR right=booleanExpression                   #logicalBinary
    | left=booleanExpression operator=OR right=booleanExpression                    #logicalBinary
    | left=booleanExpression operator=DOUBLEPIPES right=booleanExpression           #doublePipes
    ;

rowConstructor
    : LEFT_PAREN (rowConstructorItem (COMMA rowConstructorItem)*)? RIGHT_PAREN
    ;

rowConstructorItem
    : constant // duplicate constant rule for improve the parse of `insert into tbl values`
    | DEFAULT
    | namedExpression
    ;

predicate
    : NOT? kind=BETWEEN lower=valueExpression AND upper=valueExpression
    | NOT? kind=(REGEXP | RLIKE) pattern=valueExpression
    | NOT? kind=LIKE pattern=valueExpression (ESCAPE escape=valueExpression)?
    | NOT? kind=(MATCH | MATCH_ANY | MATCH_ALL | MATCH_PHRASE | MATCH_PHRASE_PREFIX | MATCH_REGEXP | MATCH_PHRASE_EDGE)
        pattern=valueExpression (USING ANALYZER analyzer=identifierOrText)?
    | NOT? kind=IN LEFT_PAREN query RIGHT_PAREN
    | NOT? kind=IN LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN
    | IS NOT? kind=NULL
    | IS NOT? kind=(TRUE | FALSE)
    ;

valueExpression
    : primaryExpression                                                                      #valueExpressionDefault
    | operator=(SUBTRACT | PLUS | TILDE) valueExpression                                     #arithmeticUnary
    // split arithmeticBinary from 1 to 5 due to they have different operator precedence
    | left=valueExpression operator=HAT right=valueExpression                                #arithmeticBinary
    | left=valueExpression operator=(ASTERISK | SLASH | MOD | MOD_ALT | DIV) right=valueExpression     #arithmeticBinary
    | left=valueExpression operator=(PLUS | SUBTRACT) right=valueExpression                  #arithmeticBinary
    | left=valueExpression operator=AMPERSAND right=valueExpression                          #arithmeticBinary
    | left=valueExpression operator=PIPE right=valueExpression                               #arithmeticBinary
    | left=valueExpression comparisonOperator right=valueExpression                          #comparison
    ;

primaryExpression
    : primaryExpressionBase primaryExpressionSuffix*
    ;

primaryExpressionBase
    : name=CURRENT_DATE                                                                        #currentDate
    | name=CURRENT_TIME                                                                        #currentTime
    | name=CURRENT_TIMESTAMP                                                                   #currentTimestamp
    | name=LOCALTIME                                                                           #localTime
    | name=LOCALTIMESTAMP                                                                      #localTimestamp
    | name=CURRENT_USER                                                                        #currentUser
    | name=SESSION_USER                                                                        #sessionUser
    | CASE caseExpression                                                                      #caseExpressionBase
    | name=CAST LEFT_PAREN expression AS castDataType RIGHT_PAREN                              #cast
    | name=TRY_CAST LEFT_PAREN expression AS castDataType RIGHT_PAREN                          #tryCast
    | DEFAULT LEFT_PAREN qualifiedName RIGHT_PAREN                                             #defaultValue
    | constant                                                                                 #constantDefault
    | interval                                                                                 #intervalLiteral
    | ASTERISK (exceptOrReplace)*                                                              #star
    | qualifiedName DOT ASTERISK (exceptOrReplace)*                                            #star
    | CHAR LEFT_PAREN
                arguments+=expression (COMMA arguments+=expression)*
                (USING charSet=identifierOrText)?
          RIGHT_PAREN                                                                          #charFunction
    | CONVERT LEFT_PAREN argument=expression
        (USING charSet=identifierOrText | COMMA castDataType) RIGHT_PAREN                      #convertExpression
    | GROUP_CONCAT LEFT_PAREN (DISTINCT|ALL)?
        (LEFT_BRACKET identifier RIGHT_BRACKET)?
        argument=expression
        (ORDER BY sortItem (COMMA sortItem)*)?
        (SEPARATOR sep=expression)? RIGHT_PAREN
        (OVER windowSpec)?                                                                     #groupConcat
    | TRIM LEFT_PAREN
        ((BOTH | LEADING | TRAILING) expression? | expression) FROM expression RIGHT_PAREN     #trim
    | (SUBSTR | SUBSTRING | MID) LEFT_PAREN
        expression FROM expression (FOR expression)? RIGHT_PAREN                               #substring
    | POSITION LEFT_PAREN expression IN expression RIGHT_PAREN                                 #position
    | (ISNULL | IS_NULL_PRED) LEFT_PAREN expression RIGHT_PAREN                                #isnull
    | IS_NOT_NULL_PRED LEFT_PAREN expression RIGHT_PAREN                                       #is_not_null_pred
    | functionCallExpression                                                                   #functionCall
    | LEFT_PAREN (query | expression) RIGHT_PAREN                                              #parenthesizedExpression
    | ATSIGN identifierOrText                                                                  #userVariable
    | DOUBLEATSIGN (kind=(GLOBAL | SESSION) DOT)? identifier                                   #systemVariable
    | BINARY? identifier                                                                       #columnReference
    | KEY (dbName=identifier DOT)? keyName=identifier                                          #encryptKey
    | EXTRACT LEFT_PAREN field=unitIdentifier FROM (DATE | TIMESTAMP)?
      source=valueExpression RIGHT_PAREN                                                       #extract
    ;

primaryExpressionSuffix
    : LEFT_BRACKET begin=valueExpression
        (COLON (end=valueExpression)?)? RIGHT_BRACKET                                          #arrayAccess
    | DOT fieldName=identifier                                                                 #dereference
    | COLLATE (identifier | STRING_LITERAL | DEFAULT)                                          #collate
    ;

caseExpression
    : whenClause+ (ELSE elseExpression=expression)? END                                        #searchedCase
    | value=expression whenClause+ (ELSE elseExpression=expression)? END                       #simpleCase
    ;

exceptOrReplace
    : EXCEPT  LEFT_PAREN namedExpressionSeq RIGHT_PAREN                                  #except
    | REPLACE LEFT_PAREN namedExpressionSeq RIGHT_PAREN                                  #replace
    ;

castDataType
    : dataType
    |(SIGNED|UNSIGNED) (INT|INTEGER)?
    ;

functionCallExpression
    : functionIdentifier
              LEFT_PAREN (
                  (DISTINCT|ALL)?
                  (LEFT_BRACKET identifier RIGHT_BRACKET)?
                  arguments+=funcExpression (COMMA arguments+=funcExpression)*
                  (ORDER BY sortItem (COMMA sortItem)*)?
              )? RIGHT_PAREN
            (OVER windowSpec)?
    ;

functionIdentifier
    : (dbName=identifier DOT)? functionNameIdentifier
    ;

functionNameIdentifier
    : identifier
    | ADD
    | CONNECTION_ID
    | CURRENT_CATALOG
    | CURRENT_USER
    | DATABASE
    | IF
    | INTERVAL
    | LEFT
    | LIKE
    | PASSWORD
    | REGEXP
    | RIGHT
    | SCHEMA
    | SESSION_USER
    | TRIM
    | USER
    ;

windowSpec
    // todo: name for windowRef; we haven't support it
    // : name=identifier
    // | LEFT_PAREN name=identifier RIGHT_PAREN
    : LEFT_PAREN
        partitionClause?
        sortClause?
        windowFrame?
        RIGHT_PAREN
    ;

windowFrame
    : frameUnits start=frameBoundary
    | frameUnits BETWEEN start=frameBoundary AND end=frameBoundary
    ;

frameUnits
    : ROWS
    | RANGE
    ;

frameBoundary
    : UNBOUNDED boundType=(PRECEDING | FOLLOWING)
    | boundType=CURRENT ROW
    | expression boundType=(PRECEDING | FOLLOWING)
    ;

qualifiedName
    : identifier (DOT identifier)*
    ;

specifiedPartition
    : TEMPORARY? PARTITION (identifier | identifierList)
    | TEMPORARY? PARTITIONS identifierList
    ;

constant
    : NULL                                                                                     #nullLiteral
    | type=(DATE | DATEV1 | DATEV2 | TIMESTAMP) STRING_LITERAL                                 #typeConstructor
    | number                                                                                   #numericLiteral
    | booleanValue                                                                             #booleanLiteral
    | BINARY? STRING_LITERAL                                                                   #stringLiteral
    | VARBINARY_LITERAL                                                                        #varbinaryLiteral
    | LEFT_BRACKET (items+=constant)? (COMMA items+=constant)* RIGHT_BRACKET                   #arrayLiteral
    | LEFT_BRACE (items+=constant COLON items+=constant)?
       (COMMA items+=constant COLON items+=constant)* RIGHT_BRACE                              #mapLiteral
    | LEFT_BRACE items+=constant (COMMA items+=constant)* RIGHT_BRACE                          #structLiteral
    | PLACEHOLDER                                                                              #placeholder
    ;

comparisonOperator
    : EQ | NEQ | LT | LTE | GT | GTE | NSEQ
    ;

booleanValue
    : TRUE | FALSE
    ;

whenClause
    : WHEN condition=expression THEN result=expression
    ;

interval
    : INTERVAL value=expression unit=unitIdentifier
    ;

unitIdentifier
	: YEAR | QUARTER | MONTH | WEEK | DAY | HOUR | MINUTE | SECOND | MICROSECOND | YEAR_MONTH
    | DAY_HOUR | DAY_MINUTE | DAY_SECOND | DAY_MICROSECOND | HOUR_MINUTE | HOUR_SECOND
    | HOUR_MICROSECOND | MINUTE_SECOND | MINUTE_MICROSECOND | SECOND_MICROSECOND
    | DAYOFWEEK | DAYOFYEAR | DOW | DOY
    ;

dataTypeWithNullable
    : dataType ((NOT)? NULL)?
    ;

dataType
    : complex=ARRAY LT dataType GT                                  #complexDataType
    | complex=MAP LT dataType COMMA dataType GT                     #complexDataType
    | complex=STRUCT LT complexColTypeList GT                       #complexDataType
    | complex=variantTypeDefinitions                                #variantPredefinedFields
    | AGG_STATE LT functionNameIdentifier
        LEFT_PAREN dataTypes+=dataTypeWithNullable
        (COMMA dataTypes+=dataTypeWithNullable)* RIGHT_PAREN GT     #aggStateDataType
    | spatialType=(GEOMETRY | GEOGRAPHY) (LEFT_PAREN crs=STRING_LITERAL
      (COMMA algorithm=STRING_LITERAL)? RIGHT_PAREN)?              #spatialDataType
    | primitiveColType (LEFT_PAREN (INTEGER_VALUE | ASTERISK)
      (COMMA INTEGER_VALUE)* RIGHT_PAREN)?                          #primitiveDataType
    ;

primitiveColType
    : type=TINYINT
    | type=SMALLINT
    | type=(INT | INTEGER)
    | type=BIGINT
    | type=LARGEINT
    | type=BOOLEAN
    | type=FLOAT
    | type=DOUBLE
    | type=DATE
    | type=DATETIME
    | type=TIME
    | type=DATEV2
    | type=DATETIMEV2
    | type=DATEV1
    | type=DATETIMEV1
    | type=TIMESTAMPTZ
    | type=TIMESTAMP_NS
    | type=BITMAP
    | type=QUANTILE_STATE
    | type=HLL
    | type=AGG_STATE
    | type=STRING
    | type=JSON
    | type=JSONB
    | type=TEXT
    | type=VARCHAR
    | type=CHAR
    | type=DECIMAL
    | type=DECIMALV2
    | type=DECIMALV3
    | type=IPV4
    | type=IPV6
    | type=UUID
    | type=VARBINARY
    | type=FILE
    | type=VARIANT
    | type=ALL
    ;

complexColTypeList
    : complexColType (COMMA complexColType)*
    ;

complexColType
    : identifier COLON dataType commentSpec?
    ;

variantTypeDefinitions
    : VARIANT LT variantSubColTypeList COMMA properties=propertyClause GT  #variant
    | VARIANT LT variantSubColTypeList GT                                  #variant
    | VARIANT LT properties=propertyClause GT                              #variant
    | VARIANT                                                              #variant
    ;

variantSubColTypeList
    : variantSubColType (COMMA variantSubColType)*
    ;
variantSubColType
    : variantSubColMatchType? STRING_LITERAL COLON dataType commentSpec?
    ;
variantSubColMatchType
    : (MATCH_NAME | MATCH_NAME_GLOB)
    ;

commentSpec
    : COMMENT STRING_LITERAL
    ;

sample
    : TABLESAMPLE LEFT_PAREN sampleMethod? RIGHT_PAREN (REPEATABLE seed=INTEGER_VALUE)?
    ;

sampleMethod
    : percentage=INTEGER_VALUE PERCENT                              #sampleByPercentile
    | INTEGER_VALUE ROWS                                            #sampleByRows
    ;

tableSnapshot
    : FOR VERSION AS OF version=(INTEGER_VALUE | STRING_LITERAL)
    | FOR TIME AS OF time=(STRING_LITERAL | INTEGER_VALUE)
    ;

// this rule is used for explicitly capturing wrong identifiers such as test-table, which should actually be `test-table`
// replace identifier with errorCapturingIdentifier where the immediate follow symbol is not an expression, otherwise
// valid expressions such as "a-b" can be recognized as an identifier
errorCapturingIdentifier
    : identifier errorCapturingIdentifierExtra?
    ;

// extra left-factoring grammar
errorCapturingIdentifierExtra
    : (SUBTRACT identifier)+ #errorIdent
    ;
finally {
    reportUnquotedIdentifier((ErrorIdentContext) $ctx);
}

identifier
    : strictIdentifier
    ;

strictIdentifier
    : IDENTIFIER              #unquotedIdentifier
    | quotedIdentifier        #quotedIdentifierAlternative
    | nonReserved             #unquotedIdentifier
    ;

quotedIdentifier
@after { replaceTokenByIdentifier($ctx, 1, true); }
    : BACKQUOTED_IDENTIFIER
    ;

number
    : SUBTRACT? INTEGER_VALUE                    #integerLiteral
    | SUBTRACT? (EXPONENT_VALUE | DECIMAL_VALUE) #decimalLiteral
    ;

dollarQuotedString
    : DOLLAR_QUOTED_STRING
    ;

// there are 1 kinds of keywords in Doris.
// - Non-reserved keywords:
//     normal version of non-reserved keywords.
// The non-reserved keywords are listed in `nonReserved`.
// TODO: need to stay consistent with the legacy
nonReserved
@after { replaceTokenByIdentifier($ctx, 0, false); }
//--DEFAULT-NON-RESERVED-START
    : ACTIONS
    | AFTER
    | AGG_STATE
    | AGGREGATE
    | ALIAS
    | ALWAYS
    | ANALYZED
    | ANN
    | ARRAY
    | ASSERT_ROWS
    | AT
    | AUTHORS
    | AUTHENTICATION
    | AUTO_INCREMENT
    | BACKENDS
    | BACKUP
    | BASELINE
    | BEGIN
    | BELONG
    | BIN
    | BINLOG
    | BITAND
    | BITMAP
    | BITMAP_EMPTY
    | BITMAP_UNION
    | BITOR
    | BITXOR
    | BLOB
    | BOOLEAN
    | BRANCH
    | BRIEF
    | BROKER
    | BUCKETS
    | BUILD
    | BUILTIN
    | CACHE
    | CACHED
    | CALL
    | CANCEL
    | CASE
    | CAST
    | CATALOG
    | CATALOGS
    | CEL
    | CHAIN
    | CIPHER
    | CHAR
    | CHARSET
    | CHECK
    | CLUSTER
    | CLUSTERS
    | COLLATION
    | COLOCATE
    | COLUMNS
    | COMMENT
    | COMMENT_START
    | COMMIT
    | COMMITTED
    | COMPACT
    | COMPLETE
    | COMPRESS_TYPE
    | COMPUTE
    | CONDITIONS
    | CONFIG
    | CONNECTION
    | CONNECTION_ID
    | CONSISTENT
    | CONSTRAINTS
    | CONVERT
    | CONVERT_LSC
    | COPY
    | COUNT
    | CREATION
    | CRON
    | CURRENT_CATALOG
    | CURRENT_DATE
    | CURRENT_TIME
    | CURRENT_TIMESTAMP
    | CURRENT_USER
    | DATA
    | DATE
    | DATETIME
    | DATETIMEV1
    | DATETIMEV2
    | DATEV1
    | DATEV2
    | DAY
    | DAYOFWEEK
    | DAYOFYEAR
    | DAYS
    | DAY_HOUR
    | DAY_MICROSECOND
    | DAY_MINUTE
    | DAY_SECOND
    | DECIMAL
    | DECIMALV2
    | DECIMALV3
    | DEFERRED
    | DEMAND
    | DIAGNOSE
    | DIAGNOSIS
    | DICTIONARIES
    | DICTIONARY
    | DISABLE
    | DISCARD
    | DISTINCTPC
    | DISTINCTPCSA
    | DO
    | DORIS_INTERNAL_TABLE_ID
    | DOW
    | DOY
    | DRY
    | DUAL
    | DYNAMIC
    | E
    | ENABLE
    | ENCRYPTION
    | ENCRYPTKEY
    | ENCRYPTKEYS
    | END
    | ENDS
    | ENGINE
    | ENGINES
    | ERRORS
    | ESCAPE
    | EVENTS
    | EVERY
    | EXCLUDE
    | EXPIRED
    | EXTERNAL
    | BLOOMFILTER
    | FALLBACK
    | FAILED_LOGIN_ATTEMPTS
    | FAST
    | FEATURE
    | FIELDS
    | FILE
    | FILTER
    | FIRST
    | FORMAT
    | FREE
    | FRONTENDS
    | FUNCTION
    | GENERATED
    | GENERIC
    | GEOGRAPHY
    | GEOMETRY
    | GLOBAL
    | GRAPH
    | GROUPING
    | GROUPS
    | GROUP_CONCAT
    | HASH
    | HASH_MAP
    | HDFS
    | HELP
    | HINT_END
    | HINT_START
    | HISTOGRAM
    | HLL_UNION
    | HOSTNAME
    | HOT
    | HOTSPOT
    | HOUR
    | HOURS
    | HOUR_MICROSECOND
    | HOUR_MINUTE
    | HOUR_SECOND
    | HUB
    | IDENTIFIED
    | IGNORE
    | IMMEDIATE
    | INCREMENTAL
    | INTEGRATION
    | INCLUDE
    | INDEXES
    | INSERT
    | INVERTED
    | IP_TRIE
    | IPV4
    | IPV6
    | IS_NOT_NULL_PRED
    | IS_NULL_PRED
    | ISNULL
    | ISOLATION
    | ISSUER
    | JOB
    | JOBS
    | JSON
    | JSONB
    | LABEL
    | LAST
    | LDAP
    | LDAP_ADMIN_PASSWORD
    | LEFT_BRACE
    | LESS
    | LEVEL
    | LINES
    | LINK
    | LOCAL
    | LOCALTIME
    | LOCALTIMESTAMP
    | LOCATION
    | LOCK
    | LOGICAL
    | MANUAL
    | MAP
    | MAPPING
    | MARK
    | MARK_CONDITION
    | MARK_SLOT
    | MATCHED
    | MATCH_ALL
    | MATCH_ANY
    | MATCH_PHRASE
    | MATCH_PHRASE_EDGE
    | MATCH_PHRASE_PREFIX
    | MATCH_REGEXP
    | MATCH_NAME
    | MATCH_NAME_GLOB
    | MATERIALIZED
    | MAX
    | MEMO
    | MERGE
    | MID
    | MIGRATE
    | MIGRATIONS
    | MIN
    | MINUTE
    | MINUTES
    | MINUTE_MICROSECOND
    | MINUTE_SECOND
    | MOD_ALT
    | MODIFY
    | MONTH
    | MTMV
    | NAME
    | NAMES
    | NULL_AWARE
    | NEGATIVE
    | NEVER
    | NEXT
    | NGRAM_BF
    | NO
    | NONE
    | NON_NULLABLE
    | NORMALIZER
    | NULLS
    | OF
    | OFF
    | OFFSET
    | OLD
    | ONLY
    | OPEN
    | OPTIMIZE
    | OPTIMIZED
    | ORDINALITY
    | PARAMETER
    | PARSED
    | PASSWORD
    | PASSWORD_EXPIRE
    | PASSWORD_HISTORY
    | PASSWORD_LOCK_TIME
    | PASSWORD_REUSE
    | PARTITIONS
    | PACKAGES
    | PATH
    | PAUSE
    | PERCENT
    | PERIOD
    | PERMISSIVE
    | PHYSICAL
    | PI
    | PLAN
    | PLANS
    | PLUGIN
    | PLUGINS
    | POLICY
    | POSITION
    | PRIVILEGES
    | PROC
    | PROCESS
    | PROCESSLIST
    | PROFILE
    | PROPERTIES
    | PROPERTY
    | PYTHON
    | QUANTILE_STATE
	| QUANTILE_UNION
	| QUARTER
    | QUERY
    | QUOTA
    | QUALIFY
    | QUEUED
    | RANDOM
    | RECENT
    | RECOVER
    | RECURSIVE
    | RECYCLE
    | REFRESH
    | REPEATABLE
    | REPLACE
    | REPLACE_IF_NOT_NULL
    | REPOSITORIES
    | REPOSITORY
    | RESOURCE
    | RESOURCES
    | RESTORE
    | RESTRICTIVE
    | RESUME
    | RETAIN
    | RETENTION
    | REQUIRE
    | RETURNS
    | REWRITTEN
    | RIGHT_BRACE
    | RLIKE
    | ROLLBACK
    | ROLLUP
    | ROOT
    | ROTATE
    | ROUTINE
    | RULE
    | RUN
    | S3
    | SAMPLE
    | SAN
    | SCHEDULE
    | SCHEDULER
    | SCHEMA
    | SECOND
    | SECOND_MICROSECOND
    | MICROSECOND
    | SEPARATOR
    | SERIALIZABLE
    | SESSION
    | SESSION_USER
    | SHAPE
    | SKEW
    | SNAPSHOT
    | SNAPSHOTS
    | SONAME
    | SPLIT
    | SQL
    | STAGE
    | STAGES
    | START
    | STARTS
    | STATS
    | STATUS
    | STOP
    | STORAGE
    | STREAM
    | STREAMS
    | STREAMING
    | STRING
    | STRUCT
    | SUBJECT
    | SUBSTR
    | SUBSTRING
    | SUM
    | TABLES
    | TAG
    | TASK
    | TASKS
    | TDE
    | TEMPORARY
    | TEXT
    | THAN
    | TIME
    | TIMESTAMP
    | TIMESTAMPTZ
    | TIMESTAMP_NS
    | TRANSACTION
    | TREE
    | TRIGGERS
    | TRUNCATE
    | TYPE
    | TYPES
    | UNCOMMITTED
    | UNLOCK
    | UNNEST
    | UNSET
    | UP
    | USER
    | UUID
    | VALUE
    | VARBINARY
    | VARCHAR
    | VARIABLE
    | VARIABLES
    | VARIANT
    | VAULT
    | VAULTS
    | VERBOSE
    | VERSION
    | VERSIONS
    | VIEW
    | VIEWS
    | WARM
    | WARNINGS
    | WEEK
    | WORK
    | YEAR
    | YEAR_MONTH
//--DEFAULT-NON-RESERVED-END
    | HBO
    ;
