#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include "Replication/DGSClaimSet.h"
#include "Replication/Enums/EDGSBehavior.h"
#include "Replication/Enums/EDGSState.h"
#include "Replication/Structs/SLoadCostBias.h"
#include "Replication/Structs/SLoadCostReport.h"

struct IReplicationView;

struct SDGSEntry
{
	std::weak_ptr<IReplicationView> view;
	SLoadCostReport confirmed;
	double startupTime = 0;
	std::atomic<SLoadCostBias> bias{SLoadCostBias{}};
	CDGSClaimSet claims;
	uint64_t lastEmpty = 0;
	uint64_t lastBind = 0;
	unsigned int connection = 0;
	size_t label = 0;
	std::atomic<EDGSState> state{EDGSState::Invalid};
	bool empty = true;

	float Score() const { return bias.load().Estimate(confirmed.score); }

	bool Ready() const
	{
		const EDGSState current = state.load();
		return current >= EDGSState::Unused && current <= EDGSState::Overloaded;
	}

	EDGSBehavior Behavior() const
	{
		switch (state.load())
		{
		case EDGSState::Working:
			return EDGSBehavior::Fill;
		case EDGSState::Underloaded:
		case EDGSState::Overloaded:
		case EDGSState::Retiring:
			return EDGSBehavior::Drain;
		default:
			return EDGSBehavior::Hold;
		}
	}
};
