#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include "Replication/Enums/EDGSState.h"

struct SDGSLabel
{
	std::string name;
	std::array<std::array<std::atomic<int32_t>, 8>, 2> counts{};
	std::optional<double> overloadedSince;
	float pendingBias = 0;
	size_t connected = 0;
	size_t required = 0;
	size_t published = 0;

	void Transition(EDGSState previous, EDGSState current, bool exclusive)
	{
		if (previous != EDGSState::Invalid)
			--counts[exclusive][static_cast<size_t>(previous)];
		if (current != EDGSState::Invalid)
			++counts[exclusive][static_cast<size_t>(current)];
	}

	void ChangeExclusivity(EDGSState state, bool exclusive)
	{
		if (state == EDGSState::Invalid)
			return;
		const size_t index = static_cast<size_t>(state);
		--counts[!exclusive][index];
		++counts[exclusive][index];
	}

	size_t Shared(EDGSState state) const
	{
		return counts[0][static_cast<size_t>(state)].load();
	}

	size_t Count(EDGSState state) const
	{
		return Shared(state) + counts[1][static_cast<size_t>(state)].load();
	}
};
