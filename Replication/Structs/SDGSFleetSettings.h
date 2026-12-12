#pragma once

#include <algorithm>
#include <climits>
#include "Replication/Enums/EDGSState.h"

struct SDGSFleetSettings
{
	int dgs_retrieval_retries = 5;
	int fleet_min = 1;
	int fleet_max = INT_MAX;
	int unused_min = 0;
	int unused_max = 4;
	float unused_timeout = 300.0f;
	float restart_days = 0;
	float underloaded_enter = 0.1f;
	float underloaded_leave = 0.2f;
	float full_leave = 0.85f;
	float full_enter = 0.9f;
	float overloaded_leave = 0.95f;
	float overloaded_enter = 1.0f;
	float balance_tolerance = 0.01f;
	float growth_delay = 1.0f;
	int growth_by_overflow = 0;
	int unused_prefer_oldest = 1;
	int claim_overload_protection_ceiling = INT_MAX;
	int claim_overload_protection_override = 0;
	int allow_claim_exclusivity = 1;
	int fresh_dgs_mode = 3;

	int Reserve() const
	{
		return std::max(0, std::min(unused_min, unused_max));
	}

	int Floor() const
	{
		return std::max({1, fleet_min, Reserve()});
	}

	EDGSState Raise(EDGSState state, float score) const
	{
		if (state == EDGSState::Underloaded && score >= underloaded_leave)
			state = EDGSState::Working;
		if (state == EDGSState::Working && score >= full_enter)
			state = EDGSState::Full;
		if (state == EDGSState::Full && score > overloaded_enter)
			state = EDGSState::Overloaded;
		return state;
	}

	EDGSState Lower(EDGSState state, float score) const
	{
		if (state == EDGSState::Overloaded && score <= overloaded_leave)
			state = EDGSState::Full;
		if (state == EDGSState::Full && score <= full_leave)
			state = EDGSState::Working;
		if (state == EDGSState::Working && score <= underloaded_enter)
			state = EDGSState::Underloaded;
		return state;
	}
};
