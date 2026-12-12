#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
#include "Replication/Structs/SDGSClaimParams.h"

class CDGSManager;

class CDGSClaim
{
public:
	CDGSClaim(SDGSClaimParams params, bool trackReplicas)
		: m_params(std::move(params))
		, m_trackReplicas(trackReplicas)
	{
		m_params.SetReservation(m_params.reservedBias);
	}

	const SDGSClaimParams& GetParams() const { return m_params; }
	bool IsRequested() const { return m_requested.load(); }
	uint16_t GetDGSIndex() const { return m_index.load(); }
	void MarkUsed() { m_used.store(true); }
	void ResetUsage() { m_used.store(false); }
	bool IsUsed() const { return m_used.load(); }

private:
	friend class CDGSManager;
	friend class CDGSClaimSet;
	friend class CDGSFleet;

	bool TracksReplicas() const
	{
		return m_trackReplicas && m_params.requireFreshDgs;
	}

	bool HasReplica(unsigned int connection) const
	{
		const uint64_t bit = uint64_t{1} << (connection % 64);
		return (m_replicaHolders[connection / 64].load() & bit) != 0;
	}

	void ClearReplicas()
	{
		for (std::atomic<uint64_t>& word : m_replicaHolders)
			word.store(0);
	}

	SDGSClaimParams m_params;
	bool m_trackReplicas;
	size_t m_label = 0;
	uint64_t m_searchStart = 0;
	uint64_t m_lastBoundOrReleased = 0;
	uint64_t m_replicaEpoch = 0;
	std::array<std::atomic<uint64_t>, 16> m_replicaHolders{};
	float m_reservation = 0;
	EDGSClaimOverloadProtection m_boundProtection = EDGSClaimOverloadProtection::Unprotected;
	std::atomic<uint16_t> m_index{std::numeric_limits<uint16_t>::max()};
	std::atomic<bool> m_requested{false};
	std::atomic<bool> m_used{false};
};
