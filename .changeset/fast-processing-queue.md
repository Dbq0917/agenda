---
'agenda': patch
---

Use an indexed binary heap for the local processing queue. Large startup fills now build in linear time, while single inserts and removals stay O(log n) and preserve due-time, priority, FIFO, and undated-job ordering.
