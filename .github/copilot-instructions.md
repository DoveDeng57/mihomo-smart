# Technical Research Instructions

## Research Principles
- Do not infer implementation behavior from names alone.
- Inspect actual source code before making architectural claims.
- Distinguish verified facts, hypotheses, and unknowns.
- Never fabricate file paths, symbols, line numbers, or test results.

## Code Analysis
- Start by identifying entry points and module boundaries.
- Trace important call chains across modules.
- Inspect configuration, dependency injection, and error handling.
- Identify concurrency, state consistency, and resource lifecycle risks.
- Check existing tests before proposing conclusions.

## Evidence
For every important conclusion, provide:
- File path and symbol name
- Relevant line range when available
- Evidence from code or tests
- Reasoning connecting evidence to conclusion
- Confidence level

## Validation
- Run focused tests or reproducible experiments when possible.
- Record commands and actual results.
- If validation cannot be performed, explicitly state why.

## Output
1. Executive summary
2. System architecture
3. Key execution paths
4. Findings and evidence
5. Risks and unresolved questions
6. Validation results
7. Recommended next steps