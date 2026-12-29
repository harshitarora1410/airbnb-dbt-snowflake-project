select
    booking_id,
    nights_booked
from {{ ref('bronze_bookings') }}
where coalesce(is_deleted, false) = false
  and (nights_booked is null or nights_booked <= 0)
