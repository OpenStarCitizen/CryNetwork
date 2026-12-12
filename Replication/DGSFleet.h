#pragma once

#include <algorithm>
#include <atomic>
#include <climits>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <mutex>
#include <string_view>
#include <vector>
#include "Replication/Structs/SDGSEntry.h"
#include "Replication/Structs/SDGSFleetSettings.h"
#include "Replication/Structs/SDGSLabel.h"

class CDGSFleet
{
public:
	SDGSFleetSettings settings;
	std::deque<SDGSEntry> workers;
	std::deque<SDGSLabel> labels{1};
	bool shardCapacityLimited = false;
	std::deque<CDGSClaim*> pending;
	uint64_t event = 0;
	uint64_t assignmentEpoch = 0;

	size_t FindLabel(std::string_view name) const
	{
		for (size_t i = 0; i < labels.size(); ++i)
		{
			if (labels[i].name == name)
				return i;
		}
		return labels.size();
	}

	bool CanAdmit(size_t label) const
	{
		return label < labels.size() && labels[label].connected < labels[label].required;
	}

	void RegisterClaim(CDGSClaim& claim)
	{
		claim.m_label = FindLabel(claim.m_params.label);
		if (claim.m_label == labels.size())
			labels.emplace_back().name = claim.m_params.label;
	}

	EDGSClaimOverloadProtection Protection(const CDGSClaim& claim) const
	{
		if (!settings.allow_claim_exclusivity && claim.m_params.protection == EDGSClaimOverloadProtection::Exclusive)
			return EDGSClaimOverloadProtection::Unprotected;
		return claim.m_params.protection;
	}

	void RequestClaim(CDGSClaim& claim, bool assignment)
	{
		if (claim.m_requested.exchange(true))
			return;
		const EDGSClaimOverloadProtection protection = Protection(claim);
		const bool shared = protection != EDGSClaimOverloadProtection::Exclusive;
		if (assignment && shared && claim.m_label == 0 && !claim.m_params.requireFreshDgs)
		{
			const uint16_t index = Assign({claim.m_params.reservedBias, 0.0f}, false);
			if (index != UINT16_MAX)
			{
				workers[index].claims.Bind(claim, index, protection, claim.m_params.reservedBias);
				return;
			}
		}
		std::lock_guard<std::mutex> lock(m_unfulfilledClaimsLock);
		claim.m_searchStart = event;
		claim.m_replicaEpoch = assignmentEpoch;
		pending.push_back(&claim);
	}

	void EvictBoundClaims(uint16_t index)
	{
		SDGSEntry& worker = workers[index];
		const std::vector<CDGSClaim*>& bound = worker.claims.Bound();
		if (bound.empty())
			return;
		for (CDGSClaim* claim : bound)
		{
			claim->m_searchStart = event;
			claim->ClearReplicas();
			claim->m_replicaEpoch = assignmentEpoch;
		}
		pending.insert(pending.begin(), bound.begin(), bound.end());
		if (worker.claims.IsExclusive())
			labels[worker.label].ChangeExclusivity(worker.state.load(), false);
		worker.claims.UnbindAll(worker.bias);
	}

	uint16_t ReleaseClaim(CDGSClaim& claim)
	{
		claim.m_lastBoundOrReleased = ++event;
		claim.ClearReplicas();
		claim.m_replicaEpoch = assignmentEpoch;
		if (!claim.m_requested.exchange(false))
			return UINT16_MAX;
		const uint16_t index = claim.GetDGSIndex();
		if (index == UINT16_MAX)
			pending.erase(std::find(pending.begin(), pending.end(), &claim));
		else
		{
			SDGSEntry& worker = workers[index];
			if (worker.claims.IsExclusive())
				labels[worker.label].ChangeExclusivity(worker.state.load(), false);
			worker.claims.Unbind(claim, worker.bias);
		}
		return index;
	}

	void UpdateRequiredUnits(double now)
	{
		for (SDGSLabel& label : labels)
			label.pendingBias = 0;
		for (const CDGSClaim* claim : pending)
		{
			const bool exclusive = Protection(*claim) == EDGSClaimOverloadProtection::Exclusive;
			labels[claim->m_label].pendingBias += exclusive ? 1.0f : std::min(1.0f, claim->m_params.reservedBias);
		}

		size_t total = 0;
		size_t connected = 0;
		size_t reserves = 0;
		for (SDGSLabel& label : labels)
		{
			const size_t reserve = label.Count(EDGSState::NotReady) + label.Count(EDGSState::Unused);
			const size_t inUse = label.connected - reserve;
			size_t needed = static_cast<size_t>(std::ceil(label.pendingBias));
			if (NeedsGrowth(label, now))
				++needed;
			label.required = inUse + std::max(reserve, needed);
			total += label.required;
			connected += label.connected;
			reserves += reserve;
		}
		const size_t minimumReserve = settings.Reserve();
		if (pending.empty() && reserves < minimumReserve)
		{
			labels.front().required += minimumReserve - reserves;
			total += minimumReserve - reserves;
		}
		const int minimum = settings.Floor();
		const size_t floor = minimum;
		if (total < floor)
		{
			labels.front().required += floor - total;
			total = floor;
		}
		m_atCapacity = false;
		if (settings.fleet_max >= minimum)
		{
			const size_t maximum = settings.fleet_max;
			m_atCapacity = connected >= maximum;
			while (total > maximum && total > connected)
			{
				SDGSLabel* largest = &labels.front();
				size_t surplus = 0;
				for (SDGSLabel& label : labels)
				{
					if (label.required - label.connected > surplus)
					{
						largest = &label;
						surplus = label.required - label.connected;
					}
				}
				--largest->required;
				--total;
			}
		}
		m_required = total;
	}

	bool ProposalChanged() const
	{
		return std::any_of(labels.begin(), labels.end(), [](const SDGSLabel& label)
		{
			return label.required != label.published;
		});
	}

	uint16_t FindUnusedWorker() const
	{
		uint16_t first = UINT16_MAX;
		for (uint16_t i = 0; i < workers.size(); ++i)
		{
			if (workers[i].state != EDGSState::Unused)
				continue;
			if (first == UINT16_MAX || workers[i].lastEmpty < workers[first].lastEmpty)
				first = i;
		}
		if (first == UINT16_MAX)
			return first;
		uint16_t oldest = first;
		for (uint16_t i = 0; i < workers.size(); ++i)
		{
			const SDGSEntry& worker = workers[i];
			if (worker.state == EDGSState::Unused && worker.label == workers[first].label && worker.startupTime < workers[oldest].startupTime)
				oldest = i;
		}
		return oldest;
	}

	uint16_t FindEntryForClaim(const CDGSClaim& claim) const
	{
		if (claim.TracksReplicas() && settings.fresh_dgs_mode == 3 && claim.m_replicaEpoch >= assignmentEpoch)
			return UINT16_MAX;
		const EDGSClaimOverloadProtection protection = Protection(claim);
		const bool exclusive = protection == EDGSClaimOverloadProtection::Exclusive;
		const bool allowOverload = OverloadingAllowed();
		uint16_t best = UINT16_MAX;
		uint16_t fallback = UINT16_MAX;
		for (uint16_t i = 0; i < workers.size(); ++i)
		{
			const SDGSEntry& worker = workers[i];
			if (!worker.Ready() || worker.claims.IsExclusive() || (exclusive && worker.state != EDGSState::Unused))
				continue;
			if (claim.m_label != 0 && worker.label != claim.m_label)
				continue;
			if (claim.m_params.requireFreshDgs && !IsFresh(worker, claim))
				continue;
			if (!exclusive && worker.Score() + claim.m_params.reservedBias > settings.overloaded_enter)
			{
				if (allowOverload && (fallback == UINT16_MAX || PreferOverload(worker, workers[fallback], claim.m_label)))
					fallback = i;
				continue;
			}
			if (best == UINT16_MAX || PreferClaim(worker, workers[best], claim.m_label, protection))
				best = i;
		}
		return best != UINT16_MAX ? best : fallback;
	}

	void SortForAssignment()
	{
		m_candidates.clear();
		for (uint16_t i = 0; i < workers.size(); ++i)
		{
			if (workers[i].Ready() && !workers[i].claims.IsExclusive())
				m_candidates.push_back(i);
		}
		std::sort(m_candidates.begin(), m_candidates.end(), [this](uint16_t left, uint16_t right)
		{
			const SDGSEntry& a = workers[left];
			const SDGSEntry& b = workers[right];
			const EDGSState leftState = a.state.load();
			const EDGSState rightState = b.state.load();
			if (leftState != rightState)
				return leftState < rightState;
			if (leftState == EDGSState::Unused)
				return settings.unused_prefer_oldest ? a.startupTime < b.startupTime : a.startupTime > b.startupTime;
			return a.Score() < b.Score();
		});
		uint32_t firstFull = 0;
		while (firstFull < m_candidates.size() && workers[m_candidates[firstFull]].state < EDGSState::Full)
			++firstFull;
		m_belowFull.store(firstFull);
		m_pivot.store(firstFull);
	}

	uint16_t Assign(SLoadCostBias delta, bool allowFull)
	{
		if (delta.reserved <= settings.overloaded_enter && delta.streaming <= settings.overloaded_enter)
		{
			uint32_t start = m_belowFull.load();
			uint32_t boundary = start;
			for (uint32_t i = start; i > 0; --i)
			{
				const uint16_t index = m_candidates[i - 1];
				if (TryAddBias(workers[index], delta, settings.overloaded_enter))
					return index;
				if (i == boundary && workers[index].state >= EDGSState::Full)
					--boundary;
			}
			if (boundary < start)
				m_belowFull.compare_exchange_strong(start, boundary);
		}
		if (!allowFull || m_candidates.empty())
			return UINT16_MAX;
		const int retries = std::max(1, settings.dgs_retrieval_retries);
		for (int attempt = 0; attempt < retries; ++attempt)
		{
			UpdatePivot();
			for (size_t i = m_pivot.load() + 1; i < m_candidates.size(); ++i)
			{
				const uint16_t index = m_candidates[i - 1];
				const SDGSEntry& next = workers[m_candidates[i]];
				float limit = next.Score();
				for (;;)
				{
					if (TryAddBias(workers[index], delta, limit))
						return index;
					const float latest = next.Score();
					if (latest <= limit)
						break;
					limit = latest;
				}
			}
		}
		UpdatePivot();
		const uint16_t last = m_candidates.back();
		return TryAddBias(workers[last], delta, std::numeric_limits<float>::max()) ? last : UINT16_MAX;
	}

private:
	bool NeedsGrowth(SDGSLabel& label, double now) const
	{
		if (!label.Shared(EDGSState::Overloaded))
		{
			label.overloadedSince.reset();
			return false;
		}
		if (!label.overloadedSince)
			label.overloadedSince = now;
		const size_t capacity = label.Shared(EDGSState::NotReady) + label.Shared(EDGSState::Unused)
			+ label.Shared(EDGSState::Underloaded) + label.Shared(EDGSState::Working);
		return settings.growth_by_overflow && !capacity && now - *label.overloadedSince >= settings.growth_delay;
	}

	bool OverloadingAllowed() const
	{
		if (m_atCapacity)
			return true;
		const int ceiling = settings.claim_overload_protection_ceiling;
		if (ceiling == INT_MAX)
			return shardCapacityLimited;
		const int limit = std::max({1, settings.fleet_min, ceiling});
		return m_required > static_cast<size_t>(limit);
	}

	bool IsFresh(const SDGSEntry& worker, const CDGSClaim& claim) const
	{
		const int mode = settings.fresh_dgs_mode;
		if (mode == 3 && claim.TracksReplicas())
			return !claim.HasReplica(worker.connection);
		if (worker.empty || worker.lastEmpty >= claim.m_searchStart)
			return true;
		if (mode >= 1 && worker.lastEmpty >= claim.m_lastBoundOrReleased)
			return true;
		return mode >= 2 && worker.lastBind < claim.m_lastBoundOrReleased;
	}

	bool PreferOverload(const SDGSEntry& a, const SDGSEntry& b, size_t label) const
	{
		if (!settings.claim_overload_protection_override && a.claims.HasProtected() != b.claims.HasProtected())
			return !a.claims.HasProtected();
		if ((a.label == label) != (b.label == label))
			return a.label == label;
		return a.Score() < b.Score();
	}

	static bool PreferClaim(const SDGSEntry& a, const SDGSEntry& b, size_t label, EDGSClaimOverloadProtection protection)
	{
		if ((a.label == label) != (b.label == label))
			return a.label == label;
		if ((a.state == EDGSState::Unused) != (b.state == EDGSState::Unused))
			return b.state == EDGSState::Unused;
		if (a.state == EDGSState::Unused)
		{
			if (a.startupTime != b.startupTime)
				return a.startupTime > b.startupTime;
		}
		else if (a.Score() != b.Score())
			return a.Score() > b.Score();
		const bool protect = protection == EDGSClaimOverloadProtection::Protected;
		return a.claims.HasProtected() == protect && b.claims.HasProtected() != protect;
	}

	void UpdatePivot()
	{
		uint32_t pivot = m_pivot.load();
		while (pivot > 0)
		{
			const uint32_t previous = pivot - 1;
			if (pivot < m_candidates.size() && workers[m_candidates[previous]].Score() > workers[m_candidates[pivot]].Score())
				break;
			if (m_pivot.compare_exchange_weak(pivot, previous))
				pivot = previous;
		}
	}

	bool TryAddBias(SDGSEntry& worker, SLoadCostBias delta, float limit)
	{
		const float increase = delta.reserved + delta.streaming;
		SLoadCostBias current = worker.bias.load();
		SLoadCostBias desired;
		do
		{
			if (current.Estimate(worker.confirmed.score) + increase > limit)
				return false;
			desired = {current.reserved + delta.reserved, current.streaming + delta.streaming};
		}
		while (!worker.bias.compare_exchange_weak(current, desired));

		const float score = desired.Estimate(worker.confirmed.score);
		EDGSState target = EDGSState::Unused;
		if (score > settings.overloaded_enter)
			target = EDGSState::Overloaded;
		else if (score >= settings.full_enter)
			target = EDGSState::Full;
		else if (score >= settings.underloaded_leave)
			target = EDGSState::Working;
		else if (score > 0)
			target = EDGSState::Underloaded;
		EDGSState previous = worker.state.load();
		while (previous < target)
		{
			if (worker.state.compare_exchange_weak(previous, target))
			{
				labels[worker.label].Transition(previous, target, false);
				break;
			}
		}
		return true;
	}

	bool m_atCapacity = false;
	size_t m_required = 0;
	std::vector<uint16_t> m_candidates;
	std::atomic<uint32_t> m_belowFull{0};
	std::atomic<uint32_t> m_pivot{0};
	std::mutex m_unfulfilledClaimsLock;
};
