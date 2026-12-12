#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>
#include "Replication/DGSClaim.h"
#include "Replication/Structs/SLoadCostBias.h"

class CDGSClaimSet
{
public:
	bool IsExclusive() const { return m_exclusive; }
	bool HasProtected() const { return m_protected != 0; }
	const std::vector<CDGSClaim*>& Bound() const { return m_bound; }

	void Bind(CDGSClaim& claim, uint16_t index, EDGSClaimOverloadProtection protection, float reservation)
	{
		{
			std::lock_guard<std::mutex> lock(m_boundClaimsLock);
			m_bound.push_back(&claim);
			if (protection == EDGSClaimOverloadProtection::Protected)
				++m_protected;
			else if (protection == EDGSClaimOverloadProtection::Exclusive)
				m_exclusive = true;
		}
		claim.m_reservation = reservation;
		claim.m_boundProtection = protection;
		claim.m_index.store(index);
	}

	void Unbind(CDGSClaim& claim, std::atomic<SLoadCostBias>& bias)
	{
		m_bound.erase(std::find(m_bound.begin(), m_bound.end(), &claim));
		if (claim.m_boundProtection == EDGSClaimOverloadProtection::Protected)
		{
			--m_protected;
		}
		m_exclusive = false;
		claim.m_index.store(UINT16_MAX);
		if (m_bound.empty())
		{
			bias.store({0.0f, bias.load().streaming});
		}
		else
		{
			SLoadCostBias::ApplyDelta(bias, -claim.m_reservation, 0.0f);
		}
	}

	void UnbindAll(std::atomic<SLoadCostBias>& bias)
	{
		for (CDGSClaim* claim : m_bound)
		{
			claim->m_index.store(UINT16_MAX);
		}
		m_bound.clear();
		m_exclusive = false;
		m_protected = 0;
		bias.store({0.0f, bias.load().streaming});
	}

private:
	std::mutex m_boundClaimsLock;
	std::vector<CDGSClaim*> m_bound;
	size_t m_protected = 0;
	bool m_exclusive = false;
};
