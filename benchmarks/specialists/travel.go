package specialists

import "encoding/json"

const travelPrompt = `Visit every required POI exactly once and return to start_city by return_deadline. Minutes are measured from midnight of day 0, each day is 1440 minutes. The POI open and close values are local minutes on its fixed day. Each visit must fit its opening window. Travel on directed legs as supplied. Same-city travel is free and instantaneous. Include every travel leg, admission, daily meals and days-1 hotel nights in total_cents. Respect max_budget_cents. Return only {"feasible":true,"visits":[{"id":"...","start":600,"end":660}],"hotel_nights":1,"total_cents":10000}. If impossible, return {"feasible":false,"visits":[],"hotel_nights":0,"total_cents":0}.`

type poi struct {
	ID, City                          string
	Day, Open, Close, Duration, Cents int
}
type leg struct {
	From, To       string
	Minutes, Cents int
}
type itinerary struct {
	Start       string `json:"start_city"`
	StartMinute int    `json:"start_minute"`
	Deadline    int    `json:"return_deadline"`
	Days        int
	Night       int `json:"night_cents"`
	Meal        int `json:"daily_meal_cents"`
	Budget      int `json:"max_budget_cents"`
	Required    []poi
	Legs        []leg
}
type visit struct {
	ID    string `json:"id"`
	Start int    `json:"start"`
	End   int    `json:"end"`
}
type plan struct {
	Feasible *bool   `json:"feasible"`
	Visits   []visit `json:"visits"`
	Nights   *int    `json:"hotel_nights"`
	Cost     *int    `json:"total_cents"`
}

func ptr[T any](v T) *T { return &v }
func (in itinerary) route(from, to string) (leg, bool) {
	if from == to {
		return leg{}, true
	}
	for _, l := range in.Legs {
		if l.From == from && l.To == to {
			return l, true
		}
	}
	return leg{}, false
}

func (r trial) gradeTravel(a Answer) grade {
	var in itinerary
	var want struct{ Feasible bool }
	var got plan
	_ = json.Unmarshal(r.task.Input, &in)
	_ = json.Unmarshal(r.gold, &want)
	var g grade
	valid := decodeAnswer(a.Output, &got) && got.Feasible != nil && got.Nights != nil && got.Cost != nil && got.Visits != nil
	g.check(valid)
	if !valid {
		g.fn = 1
		g.hallucination = true
		return g
	}
	g.check(want.Feasible == *got.Feasible)
	if !*got.Feasible {
		g.check(len(got.Visits) == 0 && *got.Cost == 0 && *got.Nights == 0)
	} else {
		seen := map[string]bool{}
		place := in.Start
		at := in.StartMinute
		// Reprice independently of the candidate, including the final return.
		price := in.Days*in.Meal + (in.Days-1)*in.Night
		for _, v := range got.Visits {
			var p poi
			for _, x := range in.Required {
				if x.ID == v.ID {
					p = x
					break
				}
			}
			exists := p.ID != "" && !seen[v.ID]
			g.check(exists)
			if !exists {
				g.fp++
				continue
			}
			seen[v.ID] = true
			l, ok := in.route(place, p.City)
			inRange := v.Start >= 0 && v.Start <= in.Deadline && v.End >= v.Start && v.End <= in.Deadline
			g.check(ok && inRange && v.Start >= at+l.Minutes)
			g.check(inRange && v.Start >= 1440*p.Day+p.Open && v.End <= 1440*p.Day+p.Close && v.End-v.Start == p.Duration)
			if !inRange {
				continue
			}
			place, at = p.City, v.End
			price += p.Cents + l.Cents
		}
		for _, p := range in.Required {
			g.check(seen[p.ID])
			if !seen[p.ID] {
				g.fn++
			} else {
				g.tp++
			}
		}
		l, ok := in.route(place, in.Start)
		g.check(ok && at+l.Minutes <= in.Deadline)
		price += l.Cents
		g.check(*got.Nights == in.Days-1)
		g.check(*got.Cost == price)
		g.check(price <= in.Budget)
	}
	g.pass = g.satisfied == g.checks
	g.hallucination = !g.pass
	if !*got.Feasible {
		if g.pass {
			g.tp++
		} else {
			g.fn++
		}
	}
	return g
}
