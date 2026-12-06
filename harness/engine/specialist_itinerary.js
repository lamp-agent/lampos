// The harness binds immutable constraints and the proposed itinerary as JSON.
// No clock, network, or tools are available to this calculation.
(function (input) {
  "use strict";
  function requireThat(ok) {
    if (!ok) throw new Error("invalid itinerary");
  }
  function integer(n, max) {
    requireThat(Number.isSafeInteger(n) && n >= 0 && n <= max);
    return n;
  }
  function clock(text) {
    requireThat(typeof text === "string" && /^([01]\d|2[0-3]):[0-5]\d$/.test(text));
    return Number(text.slice(0, 2)) * 60 + Number(text.slice(3));
  }
  function shape(obj, keys) {
    requireThat(obj && typeof obj === "object" && !Array.isArray(obj)
      && Object.keys(obj).every(k => keys.indexOf(k) !== -1));
  }
  function label(s) {
    requireThat(typeof s === "string" && s.length <= 160 && s.trim().length > 0);
    return s;
  }
  const c = input.constraints, plan = input.itinerary;
  const budget = integer(c.max_budget_cents, 1000000000000);
  const buffer = c.min_transit_minutes === undefined ? 0 : integer(c.min_transit_minutes, 1440);
  const required = c.required_pois === undefined ? [] : c.required_pois;
  requireThat(Array.isArray(required) && required.length <= 256);
  const seen = new Set();
  shape(plan, ["days", "hotel_nightly_cents"]);
  const days = plan.days;
  requireThat(Array.isArray(days) && days.length > 0 && days.length <= 31);
  const nights = days.length - 1;
  const hotel = integer(plan.hotel_nightly_cents, budget) * nights;
  let visits = 0, transit = 0, travelTime = 0, lastDate = 0, stops = 0;
  for (let i = 0; i < days.length; i++) {
    const day = days[i];
    shape(day, ["date", "visits", "rainy_day_fallback"]);
    requireThat(typeof day.date === "string" && /^\d{4}-\d\d-\d\d$/.test(day.date));
    const date = Date.parse(day.date + "T00:00:00.000Z");
    requireThat(Number.isFinite(date) && new Date(date).toISOString().slice(0, 10) === day.date
      && (!i || date - lastDate === 86400000));
    lastDate = date;
    if (day.rainy_day_fallback !== undefined) label(day.rainy_day_fallback);
    requireThat(Array.isArray(day.visits) && day.visits.length > 0);
    let end = 0;
    for (let j = 0; j < day.visits.length; j++) {
      requireThat(++stops <= 256);
      const v = day.visits[j];
      shape(v, ["poi", "city", "start", "end", "opens", "closes", "cost_cents", "transit_minutes", "transit_cents"]);
      seen.add(label(v.poi));
      if (v.city !== undefined) label(v.city);
      const start = clock(v.start), finish = clock(v.end);
      const leg = integer(v.transit_minutes, 1440);
      requireThat((j === 0 || leg >= buffer) && start >= end + leg && start < finish
        && start >= clock(v.opens) && finish <= clock(v.closes));
      // When the caller supplies verified POI windows, a proposal may narrow
      // them but may never enlarge them.
      if (c.poi_windows !== undefined) {
        requireThat(c.poi_windows && Object.prototype.hasOwnProperty.call(c.poi_windows, v.poi));
        const w = c.poi_windows[v.poi];
        requireThat(clock(w.opens) <= start && finish <= clock(w.closes));
      }
      visits += integer(v.cost_cents, budget);
      transit += integer(v.transit_cents, budget);
      travelTime += leg;
      end = finish;
    }
  }
  required.forEach(poi => requireThat(seen.has(label(poi))));
  const total = hotel + visits + transit;
  requireThat(Number.isSafeInteger(total) && total <= budget);
  return {hotel_nights: nights, hotel_cents: hotel, visit_cents: visits, transit_cents: transit,
    transit_minutes: travelTime, total_cents: total, remaining_cents: budget - total, stops: stops};
})
