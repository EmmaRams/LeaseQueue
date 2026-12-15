------------------------------ MODULE Lease --------------------------------
EXTENDS Naturals, FiniteSets
CONSTANT MaxToken, Deduplicate
VARIABLES token, active, high, receipts, charges, done
vars == <<token, active, high, receipts, charges, done>>

\* One order with an immutable amount. Token i denotes the i-th worker.
\* A stopped worker can send its ticket indefinitely after expiry.
Init == /\ token = 0 /\ active = FALSE /\ high = 0
        /\ receipts = {} /\ charges = 0 /\ done = FALSE

Take == /\ ~done /\ ~active /\ token < MaxToken
        /\ token' = token + 1 /\ active' = TRUE
        /\ UNCHANGED <<high, receipts, charges, done>>

Expire == /\ active /\ ~done /\ active' = FALSE
          /\ UNCHANGED <<token, high, receipts, charges, done>>

\* A lower token is rejected by the ledger. An equal token is a retry.
\* A higher token is also a retry for a previously paid business ID.
Pay(i) == /\ i \in 1..token /\ i >= high
          /\ high' = i
          /\ charges' = IF i = high \/ (Deduplicate /\ charges > 0)
                        THEN charges ELSE charges + 1
          /\ receipts' = receipts \cup {i}
          /\ UNCHANGED <<token, active, done>>

\* Response lost or worker disappeared. The debit and high-water mark persist.
Lose(i) == /\ i \in receipts /\ receipts' = receipts \ {i}
           /\ UNCHANGED <<token, active, high, charges, done>>

Ack(i) == /\ active /\ i = token /\ i \in receipts /\ ~done
          /\ done' = TRUE /\ active' = FALSE
          /\ UNCHANGED <<token, high, receipts, charges>>

Next == Take \/ Expire \/ (\E i \in 1..token : Pay(i) \/ Ack(i) \/ Lose(i))
Spec == Init /\ [][Next]_vars

AtMostOnce == charges <= 1
PaidBeforeDone == done => (high = token /\ charges = 1 /\ ~active)
ValidFence == /\ high <= token /\ receipts \subseteq 1..high
              /\ (charges = 0) = (high = 0)
FenceNeverDecreases == [][high' >= high]_vars
DoneIsTerminal == [][done => done']_vars

=============================================================================
