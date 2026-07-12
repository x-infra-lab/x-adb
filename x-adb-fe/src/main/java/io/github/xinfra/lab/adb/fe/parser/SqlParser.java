package io.github.xinfra.lab.adb.fe.parser;

import io.github.xinfra.lab.adb.common.exception.AnalysisException;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;

import java.util.ArrayList;
import java.util.List;

public class SqlParser {

    public List<ParsedStatement> parse(String sql) throws AnalysisException {
        MySQLLexer lexer = new MySQLLexer(CharStreams.fromString(sql));
        lexer.removeErrorListeners();
        lexer.addErrorListener(new ThrowingErrorListener());

        CommonTokenStream tokens = new CommonTokenStream(lexer);
        MySQLParser parser = new MySQLParser(tokens);
        parser.removeErrorListeners();
        parser.addErrorListener(new ThrowingErrorListener());

        MySQLParser.SqlStatementsContext tree;
        try {
            tree = parser.sqlStatements();
        } catch (RuntimeException e) {
            throw new AnalysisException("SQL parse error: " + e.getMessage());
        }

        AstBuilder builder = new AstBuilder();
        List<ParsedStatement> results = new ArrayList<>();
        for (MySQLParser.SqlStatementContext stmtCtx : tree.sqlStatement()) {
            results.add((ParsedStatement) builder.visit(stmtCtx));
        }
        return results;
    }

    public ParsedStatement parseOne(String sql) throws AnalysisException {
        List<ParsedStatement> stmts = parse(sql);
        if (stmts.size() != 1) {
            throw new AnalysisException("Expected exactly one statement, got " + stmts.size());
        }
        return stmts.get(0);
    }

    private static class ThrowingErrorListener extends BaseErrorListener {
        @Override
        public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol,
                                int line, int charPositionInLine, String msg,
                                RecognitionException e) {
            throw new RuntimeException("line " + line + ":" + charPositionInLine + " " + msg);
        }
    }
}
