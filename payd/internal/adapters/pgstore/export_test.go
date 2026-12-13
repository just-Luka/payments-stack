package pgstore

// ClaimDueSQL lets the tests of the query plan run the statement that the
// saga runner's claim runs, not a copy of it.
const ClaimDueSQL = sqlClaimDue
