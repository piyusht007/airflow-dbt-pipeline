-- A ticket can never be resolved before it was created, and resolved tickets must carry a timestamp.
select ticket_id, status, created_at, resolved_at
from {{ ref('fct_tickets') }}
where resolved_at < created_at
   or (status = 'resolved' and resolved_at is null)
   or (status <> 'resolved' and resolved_at is not null)
