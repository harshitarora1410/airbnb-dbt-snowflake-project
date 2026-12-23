select
    booking_id,
    booking_amount
from {{ ref('bronze_bookings') }}
where coalesce(is_deleted, false) = false
  and (booking_amount is null or booking_amount < 0)
