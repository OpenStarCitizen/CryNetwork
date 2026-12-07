#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <unordered_map>
#include <vector>
#include <CigAssert.h>
#include <CryTimeValue.h>
#include <CigError.h>
#include <INetwork.h>
#include "Utils/NetTimer.h"

struct IReplicationView;
struct SDGSManagerConfig;

class CDGSManager
{
public:
	using TIndex = uint16_t;
	static constexpr TIndex INVALID_INDEX = std::numeric_limits<TIndex>::max();

	enum class EDGSPhase : uint8_t
	{
		Maintenance = 0,
		Assignment = 1,
	};

	using EPhase = EDGSPhase;

	enum EDGSState : uint8_t
	{
		eDS_Invalid = 0,
		eDS_NotReady = 1,
		eDS_Unused = 2,
		eDS_Underloaded = 3,
		eDS_Working = 4,
		eDS_Full = 5,
		eDS_Overloaded = 6,
		eDS_Retiring = 7,
		eDS_COUNT = 8,
	};

	enum ESignal : uint8_t
	{
		eS_ReadyForWork = 0,
		eS_WorkAssigned = 1,
		eS_Unused = 2,
		eS_Timeout = 3,
		eS_LoadTooLow = 4,
		eS_LoadTooHigh = 5,
		eS_Retire = 6,
		eS_COUNT = 7,
	};

	enum class EBehavior : uint8_t
	{
		Hold = 1,
		Drain = 2,
	};

	enum class EDGSFilter : uint8_t
	{
		ExcludeDrain = 0,
		IncludeDrain = 1,
	};

	enum class ESortDirection : int
	{
		LowestFirst = 0,
		HighestFirst = 1,
		AgeOrder = 2,
	};

	struct alignas(8) SDGSEntry
	{
		std::weak_ptr<IReplicationView> m_pServerView;
		float m_confirmedScore;
		EDGSState m_currentState;
		CTimeValue m_startupTime;
		std::atomic<float> m_bias;

		SDGSEntry()
			: m_confirmedScore(0.0f)
			, m_currentState(eDS_Invalid)
			, m_startupTime(0LL)
			, m_bias(0.0f)
		{
		}

		SDGSEntry(SDGSEntry&& other) noexcept
			: m_pServerView(std::move(other.m_pServerView))
			, m_confirmedScore(other.m_confirmedScore)
			, m_currentState(other.m_currentState)
			, m_startupTime(other.m_startupTime)
			, m_bias(other.m_bias.load())
		{
		}

		SDGSEntry& operator=(SDGSEntry&& other) noexcept
		{
			m_pServerView = std::move(other.m_pServerView);
			m_confirmedScore = other.m_confirmedScore;
			m_currentState = other.m_currentState;
			m_startupTime = other.m_startupTime;
			m_bias.store(other.m_bias.load());
			return *this;
		}
	};

	struct SDGSData
	{
		std::vector<SDGSEntry> m_entries;
		std::vector<uint16_t> m_idFreeList;

		void Reset(uint16_t index);
	};

	static const EDGSState s_transistionTable[eDS_COUNT][eS_COUNT];
	static const EBehavior s_behaviors[eDS_COUNT];

	CDGSManager();

	void NetworkTick();
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSConnected(std::shared_ptr<IReplicationView> pServerView);
	void OnDGSDisconnected(std::shared_ptr<IReplicationView> pServerView);
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSReadyForWork(std::shared_ptr<IReplicationView> pServerView);
	void OnDGSRetired(std::shared_ptr<IReplicationView> pView);
	CigOptionalErrorResult<SDisconnectionInfo> OnDGSUnused(std::shared_ptr<IReplicationView> pServerView);

	void OnDGSUsed(std::shared_ptr<IReplicationView> pServerView)
	{
		AssertPhase(EDGSPhase::Maintenance);
		if (pServerView == nullptr || pServerView->GetRemoteHostType() != EHostType::GameServer)
		{
			return;
		}

		const uint16_t index = GetIndexForConnection(pServerView->GetConnectionId().GetIndex());
		if (index != INVALID_INDEX && GetDGSState(index) == eDS_Unused)
		{
			const EDGSState nextState = s_transistionTable[eDS_Unused][eS_WorkAssigned];
			if (nextState != eDS_Invalid)
			{
				TransitionDGSToState(index, nextState);
				UpdateScalingProposal();
			}
		}
	}

	void AssertPhase(EDGSPhase phase) const
	{
		CRY_ASSERT(m_phase == phase);
	}

	void SetPhase(EDGSPhase phase)
	{
		m_phase = phase;
	}

	template<typename TBitSet>
	std::weak_ptr<IReplicationView> GetBestDGS(const TBitSet& connections, EDGSFilter filter) const
	{
		AssertPhase(EDGSPhase::Assignment);
		if (!HasMinimumDGSCountForAssignment())
		{
			return std::weak_ptr<IReplicationView>();
		}

		uint16_t bestIndex = INVALID_INDEX;
		float bestScore = 0.0f;
		EBehavior bestBehavior = static_cast<EBehavior>(0);

		connections.ForEachBitSet([this, filter, &bestIndex, &bestScore, &bestBehavior](unsigned int connIndex)
		{
			const uint16_t dgsIndex = GetIndexForConnection(connIndex);
			if (dgsIndex == INVALID_INDEX)
			{
				return;
			}

			const EBehavior behavior = GetDGSBehavior(dgsIndex);
			if (filter != EDGSFilter::IncludeDrain && behavior == EBehavior::Drain)
			{
				return;
			}

			const float score = GetDGSEstimatedScore(dgsIndex);
			if (bestIndex == INVALID_INDEX ||
				(bestBehavior != EBehavior::Hold && behavior == EBehavior::Hold) ||
				(behavior == bestBehavior && score < bestScore))
			{
				bestIndex = dgsIndex;
				bestScore = score;
				bestBehavior = behavior;
			}
		});

		if (bestIndex == INVALID_INDEX)
		{
			return std::weak_ptr<IReplicationView>();
		}

		CRY_ASSERT((filter == EDGSFilter::IncludeDrain) || (bestBehavior != EBehavior::Drain));
		return GetDGSView(bestIndex);
	}

private:
	friend class CReplicationModel;
	friend class CDGSAssignmentManager;

	void Add(std::shared_ptr<IReplicationView> pServerView);
	void Remove(std::shared_ptr<IReplicationView> pServerView);
	void Disconnect(std::shared_ptr<IReplicationView> pServerView, SDisconnectionInfo&& info);
	uint16_t GetIndexForConnection(unsigned int connectionIndex) const;
	void TransitionDGSToState(uint16_t index, EDGSState newState);
	std::weak_ptr<IReplicationView> GetBestDGSInternal(float balanceBias);
	EDGSState GetDGSState(uint16_t index) const;
	std::weak_ptr<IReplicationView> GetDGSView(uint16_t index) const;
	float GetDGSEstimatedScore(uint16_t index) const;
	EBehavior GetDGSBehavior(uint16_t index) const;
	void UpdateConfirmedScore(uint16_t index, float score);
	void UpdateEstimatedBias(uint16_t index, float bias, bool isDelta);
	size_t ComputeNeededDGSCount() const;
	void UpdateScalingProposal();
	void SortListByLowestLoad(std::vector<uint16_t>& list);
	void SortListByHighestLoad(std::vector<uint16_t>& list);
	bool HasMinimumDGSCountForAssignment() const;

	std::unordered_map<unsigned int, uint16_t> m_IdToIndex;
	SDGSData m_dgsData;
	EDGSPhase m_phase;
	SDGSManagerConfig* m_config;
	CNetTimer m_unusedTimer;
	CNetTimer m_retiringTimer;
	uint64_t m_timerScheduledCount;
	unsigned int m_maxDGSCount;
	std::array<std::vector<uint16_t>, eDS_COUNT> m_sortedLists;
	std::array<bool, eDS_COUNT> m_sortedListsDirtyFlags;
};
