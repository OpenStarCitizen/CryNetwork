#include "StdAfx.h"
#include "Replication/DGSManager.h"

#include <algorithm>
#include <limits>
#include <utility>
#include <EASTL/vector.h>
#include <CigTrace.h>
#include <ICigServices.h>
#include <ICigStartupConfig.h>
#include <ISystem.h>
#include <ITimer.h>
#include <Profiling/CigProfile.Collecting.h>
#include <StartupConfig/CigStartupConfig.h>
#include "Replication/IReplicationView.h"

struct SDGSManagerConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SDGSManagerConfig>;
	friend class ICigStartupConfig;

	explicit SDGSManagerConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<int> assign_when_all_dgs_connected;
	StartupConfig::SValue<int> prioritize_unused;
	StartupConfig::SValue<float> dgs_retrieval_retries;
	StartupConfig::SValue<int> fleet_min;
	StartupConfig::SValue<int> fleet_max;
	StartupConfig::SValue<int> unused_min;
	StartupConfig::SValue<int> unused_max;
	StartupConfig::SValue<float> unused_timeout;
	StartupConfig::SValue<float> restart_days;
	StartupConfig::SValue<float> underloaded_enter;
	StartupConfig::SValue<float> underloaded_leave;
	StartupConfig::SValue<float> full_leave;
	StartupConfig::SValue<float> full_enter;
	StartupConfig::SValue<float> overloaded_leave;
	StartupConfig::SValue<float> overloaded_enter;
	StartupConfig::SValue<float> balance_tolerance;
};

SDGSManagerConfig::SDGSManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "dgs_manager", "DGS Manager settings")
	, assign_when_all_dgs_connected(this, "assign_when_all_dgs_connected", 0)
	, prioritize_unused(this, "prioritize_unused", 0)
	, dgs_retrieval_retries(this, "dgs_retrieval_retries", 5.0f)
	, fleet_min(this, "fleet_min", 1)
	, fleet_max(this, "fleet_max", 100)
	, unused_min(this, "unused_min", 1)
	, unused_max(this, "unused_max", 10)
	, unused_timeout(this, "unused_timeout", 300.0f)
	, restart_days(this, "restart_days", 0.0f)
	, underloaded_enter(this, "underloaded_enter", 0.1f)
	, underloaded_leave(this, "underloaded_leave", 0.2f)
	, full_leave(this, "full_leave", 0.85f)
	, full_enter(this, "full_enter", 0.9f)
	, overloaded_leave(this, "overloaded_leave", 0.95f)
	, overloaded_enter(this, "overloaded_enter", 1.0f)
	, balance_tolerance(this, "balance_tolerance", 0.01f)
{
}

StartupConfig::SAutoRegisterConfig<SDGSManagerConfig> g_AutoRegConfigSDGSManagerConfig;

const CDGSManager::EDGSState CDGSManager::s_transistionTable[CDGSManager::eDS_COUNT][CDGSManager::eS_COUNT] =
{
	{ eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid },
	{ eDS_Unused, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Retiring },
	{ eDS_Invalid, eDS_Underloaded, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Retiring },
	{ eDS_Invalid, eDS_Invalid, eDS_Unused, eDS_Invalid, eDS_Invalid, eDS_Working, eDS_Retiring },
	{ eDS_Invalid, eDS_Invalid, eDS_Unused, eDS_Invalid, eDS_Underloaded, eDS_Full, eDS_Retiring },
	{ eDS_Invalid, eDS_Invalid, eDS_Unused, eDS_Invalid, eDS_Working, eDS_Overloaded, eDS_Retiring },
	{ eDS_Invalid, eDS_Invalid, eDS_Unused, eDS_Invalid, eDS_Full, eDS_Invalid, eDS_Retiring },
	{ eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid, eDS_Invalid },
};

const CDGSManager::EBehavior CDGSManager::s_behaviors[CDGSManager::eDS_COUNT] =
{
	EBehavior::Drain,
	EBehavior::Drain,
	EBehavior::Hold,
	EBehavior::Hold,
	EBehavior::Hold,
	EBehavior::Drain,
	EBehavior::Drain,
	EBehavior::Drain,
};

void CDGSManager::SDGSData::Reset(uint16_t index)
{
	m_entries[index].m_pServerView.reset();
	m_entries[index].m_confirmedScore = 0.0f;
	m_entries[index].m_bias.store(0.0f);
	m_entries[index].m_currentState = eDS_Invalid;
	m_entries[index].m_startupTime.SetValue(0LL);
}

CDGSManager::CDGSManager()
	: m_phase(EDGSPhase::Maintenance)
	, m_config(&gEnv->pStartupConfig->GetConfig<SDGSManagerConfig>())
	, m_timerScheduledCount(0)
	, m_maxDGSCount(0)
{
	m_sortedListsDirtyFlags[0] = true;
	for (size_t i = 1; i < eDS_COUNT; ++i)
	{
		m_sortedListsDirtyFlags[i] = false;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"DGSManager Enabled",
		"Initializing the DGS manager",
		STraceScope::GetTraceId());

	UpdateScalingProposal();
}

void CDGSManager::NetworkTick()
{
	AssertPhase(EDGSPhase::Maintenance);
	m_retiringTimer.Update();
	m_unusedTimer.Update();

	bool needsProposalUpdate = false;
	if (m_sortedListsDirtyFlags[eDS_Invalid])
	{
		AssertPhase(EDGSPhase::Maintenance);
		m_sortedListsDirtyFlags[eDS_Invalid] = false;
		needsProposalUpdate = true;
	}
	if (m_sortedListsDirtyFlags[eDS_NotReady])
	{
		AssertPhase(EDGSPhase::Maintenance);
		m_sortedListsDirtyFlags[eDS_NotReady] = false;
		needsProposalUpdate = true;
	}
	if (m_sortedListsDirtyFlags[eDS_Unused])
	{
		AssertPhase(EDGSPhase::Maintenance);
		SortListByLowestLoad(m_sortedLists[eDS_Unused]);
		needsProposalUpdate = true;
		m_sortedListsDirtyFlags[eDS_Unused] = false;
	}
	if (m_sortedListsDirtyFlags[eDS_Underloaded])
	{
		AssertPhase(EDGSPhase::Maintenance);
		SortListByHighestLoad(m_sortedLists[eDS_Underloaded]);
		needsProposalUpdate = true;
		m_sortedListsDirtyFlags[eDS_Underloaded] = false;
	}
	if (m_sortedListsDirtyFlags[eDS_Working])
	{
		AssertPhase(EDGSPhase::Maintenance);
		SortListByLowestLoad(m_sortedLists[eDS_Working]);
		needsProposalUpdate = true;
		m_sortedListsDirtyFlags[eDS_Working] = false;
	}
	if (m_sortedListsDirtyFlags[eDS_Full])
	{
		AssertPhase(EDGSPhase::Maintenance);
		SortListByLowestLoad(m_sortedLists[eDS_Full]);
		needsProposalUpdate = true;
		m_sortedListsDirtyFlags[eDS_Full] = false;
	}
	if (m_sortedListsDirtyFlags[eDS_Overloaded])
	{
		AssertPhase(EDGSPhase::Maintenance);
		SortListByLowestLoad(m_sortedLists[eDS_Overloaded]);
		needsProposalUpdate = true;
		m_sortedListsDirtyFlags[eDS_Overloaded] = false;
	}
	if (m_sortedListsDirtyFlags[eDS_Retiring])
	{
		AssertPhase(EDGSPhase::Maintenance);
		m_sortedListsDirtyFlags[eDS_Retiring] = false;
		UpdateScalingProposal();
	}
	else if (needsProposalUpdate)
	{
		UpdateScalingProposal();
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSConnected(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);

	if (pServerView == nullptr || pServerView->GetRemoteHostType() != EHostType::GameServer)
	{
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	if (m_IdToIndex.size() >= static_cast<size_t>(m_config->fleet_max.m_value))
	{
		Remove(pServerView);
		return SDisconnectionInfo(30072, "%s", "DGS count exceeds the configured maximum");
	}

	Add(pServerView);

	const SConnectionId& connId = pServerView->GetConnectionId();
	const uint16_t index = GetIndexForConnection(connId.GetIndex());
	CRY_ASSERT(index != INVALID_INDEX);

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
		"DGS Connected",
		"name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$",
		STraceScope::GetTraceId(),
		pServerView->GetProcessName(),
		connId.GetIndex(),
		connId.GetSalt(),
		pServerView->GetRemoteNetworkNodeId().m_guid,
		index,
		static_cast<unsigned int>(GetDGSState(index)));

	const CTimeValue restartDelay = CTimeValue(m_config->restart_days.m_value * 86400.0f);
	if (restartDelay > CTimeValue(0LL))
	{
		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		std::weak_ptr<IReplicationView> pWeakView = pServerView;
		m_retiringTimer.AddTimer(now + restartDelay, [this, pWeakView](CTimeValue)
		{
			if (std::shared_ptr<IReplicationView> pView = pWeakView.lock())
			{
				OnDGSRetired(pView);
			}
		});
	}

	return CigOptionalErrorResult<SDisconnectionInfo>();
}

void CDGSManager::OnDGSDisconnected(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView == nullptr || pServerView->GetRemoteHostType() != EHostType::GameServer)
	{
		return;
	}

	const SConnectionId& connId = pServerView->GetConnectionId();
	const uint16_t index = GetIndexForConnection(connId.GetIndex());
	if (index != INVALID_INDEX)
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"DGS Disconnected",
			"name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$",
			STraceScope::GetTraceId(),
			pServerView->GetProcessName(),
			connId.GetIndex(),
			connId.GetSalt(),
			pServerView->GetRemoteNetworkNodeId().m_guid,
			index,
			static_cast<unsigned int>(GetDGSState(index)));
	}

	Remove(pServerView);
	UpdateScalingProposal();
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSReadyForWork(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView->GetRemoteHostType() != EHostType::GameServer)
	{
		CRY_ASSERT_MESSAGE(false, "Should only be called for remote game servers");
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	const uint16_t index = GetIndexForConnection(pServerView->GetConnectionId().GetIndex());
	if (index == INVALID_INDEX)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown DGS signaled as Ready for Work");
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	CRY_ASSERT(GetDGSState(index) == eDS_NotReady);
	return OnDGSUnused(pServerView);
}

void CDGSManager::OnDGSRetired(std::shared_ptr<IReplicationView> pView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pView->GetRemoteHostType() != EHostType::GameServer)
	{
		CRY_ASSERT_MESSAGE(false, "Should only be called for remote game servers");
		return;
	}

	const uint16_t index = GetIndexForConnection(pView->GetConnectionId().GetIndex());
	if (index == INVALID_INDEX)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown DGS requested to be retired");
		return;
	}

	const EDGSState currentState = GetDGSState(index);
	CRY_ASSERT(currentState != eDS_Retiring);

	EDGSState nextState = s_transistionTable[currentState][eS_Retire];
	if (nextState == eDS_Invalid)
	{
		CRY_ASSERT_MESSAGE(false, "Undefined transition between two DGS states");
		nextState = currentState;
	}

	TransitionDGSToState(index, nextState);
	UpdateScalingProposal();

	if (currentState <= eDS_Unused)
	{
		Disconnect(std::move(pView), SDisconnectionInfo(30075, "Retired DGS"));
	}
}

CigOptionalErrorResult<SDisconnectionInfo> CDGSManager::OnDGSUnused(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView->GetRemoteHostType() != EHostType::GameServer)
	{
		CRY_ASSERT_MESSAGE(false, "Should only be called for remote game servers");
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	const uint16_t index = GetIndexForConnection(pServerView->GetConnectionId().GetIndex());
	if (index == INVALID_INDEX)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown DGS signaled as Unused");
		return CigOptionalErrorResult<SDisconnectionInfo>();
	}

	if (GetDGSState(index) == eDS_Retiring)
	{
		Remove(pServerView);
		return SDisconnectionInfo(30075, "%s", "Retired DGS");
	}

	const size_t oldUnusedCount = m_sortedLists[eDS_Unused].size();
	CRY_ASSERT(GetDGSState(index) != eDS_Unused);
	TransitionDGSToState(index, eDS_Unused);

	const size_t newUnusedCount = m_sortedLists[eDS_Unused].size();
	CigOptionalErrorResult<SDisconnectionInfo> result;

	if (newUnusedCount > static_cast<size_t>(m_config->unused_max.m_value))
	{
		const uint16_t victimIndex = m_sortedLists[eDS_Unused].back();
		if (std::shared_ptr<IReplicationView> pVictimView = GetDGSView(victimIndex).lock())
		{
			SDisconnectionInfo info(30074, "%s", "Unused DGS over the maximum allowed amount");
			if (pVictimView == pServerView)
			{
				Remove(pVictimView);
				result = std::move(info);
			}
			else
			{
				Disconnect(pVictimView, std::move(info));
			}
		}
	}

	const size_t unusedMin = static_cast<size_t>(m_config->unused_min.m_value);
	if (newUnusedCount > unusedMin && oldUnusedCount <= unusedMin)
	{
		const CTimeValue delay = CTimeValue(m_config->unused_timeout.m_value);
		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		const uint64_t scheduledCount = ++m_timerScheduledCount;

		m_unusedTimer.AddTimer(now + delay, [this, scheduledCount](CTimeValue)
		{
			if (m_sortedLists[eDS_Unused].size() > static_cast<size_t>(m_config->unused_min.m_value) &&
				scheduledCount == m_timerScheduledCount)
			{
				while (m_sortedLists[eDS_Unused].size() > static_cast<size_t>(m_config->unused_min.m_value))
				{
					const uint16_t victimIndex = m_sortedLists[eDS_Unused].back();
					SDisconnectionInfo info(30073, "Unused DGS timeout");
					if (std::shared_ptr<IReplicationView> pVictimView = GetDGSView(victimIndex).lock())
					{
						Disconnect(pVictimView, std::move(info));
					}
					else
					{
						break;
					}
				}
			}
		});
	}

	return result;
}

void CDGSManager::Add(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView == nullptr)
	{
		return;
	}

	const SConnectionId connId = pServerView->GetConnectionId();
	if (GetIndexForConnection(connId.GetIndex()) != INVALID_INDEX)
	{
		return;
	}

	uint16_t index = INVALID_INDEX;
	if (m_dgsData.m_idFreeList.empty())
	{
		CRY_ASSERT(m_dgsData.m_entries.size() < std::numeric_limits<TIndex>::max());
		index = static_cast<uint16_t>(m_dgsData.m_entries.size());
		m_dgsData.m_entries.emplace_back();
		m_dgsData.Reset(index);
	}
	else
	{
		index = m_dgsData.m_idFreeList.back();
		m_dgsData.m_idFreeList.pop_back();
	}

	CRY_ASSERT(index != INVALID_INDEX);
	m_dgsData.m_entries[index].m_pServerView = pServerView;
	m_dgsData.m_entries[index].m_startupTime = gEnv->pTimer->GetAsyncTime();
	m_IdToIndex[connId.GetIndex()] = index;
	TransitionDGSToState(index, eDS_NotReady);
}

void CDGSManager::Remove(std::shared_ptr<IReplicationView> pServerView)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView == nullptr)
	{
		return;
	}

	const SConnectionId connId = pServerView->GetConnectionId();
	const std::unordered_map<unsigned int, uint16_t>::iterator it = m_IdToIndex.find(connId.GetIndex());
	if (it != m_IdToIndex.end())
	{
		const uint16_t index = it->second;
		TransitionDGSToState(index, eDS_Invalid);
		m_IdToIndex.erase(it);

		if (index < m_dgsData.m_entries.size())
		{
			if (index == m_dgsData.m_entries.size() - 1)
			{
				m_dgsData.m_entries.pop_back();
			}
			else
			{
				m_dgsData.Reset(index);
				m_dgsData.m_idFreeList.push_back(index);
			}
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Attempting to remove an out-of-bounds index");
		}
	}
}

void CDGSManager::Disconnect(std::shared_ptr<IReplicationView> pServerView, SDisconnectionInfo&& info)
{
	AssertPhase(EDGSPhase::Maintenance);
	if (pServerView != nullptr)
	{
		pServerView->Disconnect(info);
		Remove(pServerView);
	}
}

uint16_t CDGSManager::GetIndexForConnection(unsigned int connectionIndex) const
{
	const std::unordered_map<unsigned int, uint16_t>::const_iterator it = m_IdToIndex.find(connectionIndex);
	return (it != m_IdToIndex.end()) ? it->second : INVALID_INDEX;
}

void CDGSManager::TransitionDGSToState(uint16_t index, EDGSState newState)
{
	AssertPhase(EDGSPhase::Maintenance);
	const EDGSState currentState = GetDGSState(index);
	if (currentState == newState)
	{
		if (currentState != eDS_Invalid)
		{
			CRY_ASSERT((currentState == eDS_Invalid) || (std::find(m_sortedLists[currentState].begin(), m_sortedLists[currentState].end(), index) != m_sortedLists[currentState].end()));
		}
		return;
	}

	m_dgsData.m_entries[index].m_currentState = newState;

	if (std::shared_ptr<IReplicationView> pView = GetDGSView(index).lock())
	{
		const SConnectionId& connId = pView->GetConnectionId();
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"DGS State Transition",
			"DGS changed state - name=$$ connection={$$, $$} node_id=$$ index=$$ oldState=$$ newState=$$",
			STraceScope::GetTraceId(),
			pView->GetProcessName(),
			connId.GetIndex(),
			connId.GetSalt(),
			pView->GetRemoteNetworkNodeId().m_guid,
			index,
			static_cast<unsigned int>(newState),
			static_cast<unsigned int>(currentState));
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Invalid DGS View during state transition");
	}

	std::vector<uint16_t>& oldList = m_sortedLists[currentState];
	const std::vector<uint16_t>::iterator foundIt = std::find(oldList.begin(), oldList.end(), index);
	const bool found = (foundIt != oldList.end());
	if (found)
	{
		oldList.erase(foundIt);
	}
	CRY_ASSERT_MESSAGE((currentState == eDS_Invalid) || found, "DGS is not in the correct sorted list");

	if (newState != eDS_Invalid)
	{
		m_sortedLists[newState].push_back(index);
		m_sortedListsDirtyFlags[newState] = true;
	}
}

std::weak_ptr<IReplicationView> CDGSManager::GetBestDGSInternal(float balanceBias)
{
	AssertPhase(EDGSPhase::Assignment);
	CIG_PROFILE_FUNCTION(ePS_Network);

	if (!HasMinimumDGSCountForAssignment())
	{
		return std::weak_ptr<IReplicationView>();
	}

	const EDGSState searchOrder[5] =
	{
		(m_config->prioritize_unused.m_value != 0) ? eDS_Unused : eDS_Working,
		eDS_Underloaded,
		(m_config->prioritize_unused.m_value != 0) ? eDS_Working : eDS_Unused,
		eDS_Full,
		eDS_Overloaded,
	};

	EDGSState selectedState = eDS_Invalid;
	for (const EDGSState candidateState : searchOrder)
	{
		if (!m_sortedLists[candidateState].empty())
		{
			selectedState = candidateState;
			break;
		}
	}

	if (selectedState == eDS_Invalid)
	{
		return std::weak_ptr<IReplicationView>();
	}

	std::vector<uint16_t>& list = m_sortedLists[selectedState];
	ESortDirection sortDirection = ESortDirection::LowestFirst;
	if (selectedState == eDS_Underloaded)
	{
		sortDirection = ESortDirection::HighestFirst;
	}
	else if (selectedState == eDS_Unused)
	{
		sortDirection = ESortDirection::AgeOrder;
	}

	if (list.size() == 1 || sortDirection == ESortDirection::HighestFirst || sortDirection == ESortDirection::AgeOrder)
	{
		const uint16_t chosenIndex = list.front();
		SDGSEntry& entry = m_dgsData.m_entries[chosenIndex];
		float currentBias = entry.m_bias.load();
		while (!entry.m_bias.compare_exchange_weak(currentBias, currentBias + balanceBias))
		{
		}
		m_sortedListsDirtyFlags[selectedState] = true;
		return entry.m_pServerView;
	}

	const uint64_t maxRetries = static_cast<uint64_t>(m_config->dgs_retrieval_retries.m_value);
	for (uint64_t retry = 0; retry < maxRetries; ++retry)
	{
		for (size_t i = 0; i < list.size(); ++i)
		{
			const uint16_t dgsIndex = list[i];
			const float currentScore = GetDGSEstimatedScore(dgsIndex);
			if (i + 1 < list.size())
			{
				const uint16_t nextIndex = list[i + 1];
				const float nextScore = GetDGSEstimatedScore(nextIndex);
				if (currentScore + balanceBias <= nextScore)
				{
					SDGSEntry& entry = m_dgsData.m_entries[dgsIndex];
					float expectedBias = entry.m_bias.load();
					if (entry.m_bias.compare_exchange_strong(expectedBias, expectedBias + balanceBias))
					{
						m_sortedListsDirtyFlags[selectedState] = true;
						return entry.m_pServerView;
					}
				}
			}
			else if (i > 0)
			{
				const uint16_t prevIndex = list[i - 1];
				const float prevScore = GetDGSEstimatedScore(prevIndex);
				if (currentScore < prevScore + balanceBias)
				{
					SDGSEntry& entry = m_dgsData.m_entries[dgsIndex];
					float expectedBias = entry.m_bias.load();
					if (entry.m_bias.compare_exchange_strong(expectedBias, expectedBias + balanceBias))
					{
						m_sortedListsDirtyFlags[selectedState] = true;
						return entry.m_pServerView;
					}
				}
			}
		}
	}

	const uint16_t fallbackIndex = list.back();
	SDGSEntry& fallbackEntry = m_dgsData.m_entries[fallbackIndex];
	float currentBias = fallbackEntry.m_bias.load();
	while (!fallbackEntry.m_bias.compare_exchange_weak(currentBias, currentBias + balanceBias))
	{
	}
	m_sortedListsDirtyFlags[selectedState] = true;
	return fallbackEntry.m_pServerView;
}

CDGSManager::EDGSState CDGSManager::GetDGSState(uint16_t index) const
{
	CRY_ASSERT(index != INVALID_INDEX);
	CRY_ASSERT(index < m_dgsData.m_entries.size());
	return m_dgsData.m_entries[index].m_currentState;
}

std::weak_ptr<IReplicationView> CDGSManager::GetDGSView(uint16_t index) const
{
	CRY_ASSERT(index != INVALID_INDEX);
	CRY_ASSERT(index < m_dgsData.m_entries.size());
	return m_dgsData.m_entries[index].m_pServerView;
}

float CDGSManager::GetDGSEstimatedScore(uint16_t index) const
{
	CRY_ASSERT(index != INVALID_INDEX);
	CRY_ASSERT(index < m_dgsData.m_entries.size());
	const SDGSEntry& entry = m_dgsData.m_entries[index];
	return entry.m_confirmedScore + entry.m_bias.load();
}

CDGSManager::EBehavior CDGSManager::GetDGSBehavior(uint16_t index) const
{
	CRY_ASSERT(index != INVALID_INDEX);
	CRY_ASSERT(index < m_dgsData.m_entries.size());
	return s_behaviors[m_dgsData.m_entries[index].m_currentState];
}

void CDGSManager::UpdateConfirmedScore(uint16_t index, float score)
{
	AssertPhase(EDGSPhase::Maintenance);
	const float oldScore = GetDGSEstimatedScore(index);
	m_dgsData.m_entries[index].m_confirmedScore = score;

	if (GetDGSState(index) > eDS_Unused)
	{
		const float newScore = GetDGSEstimatedScore(index);
		if (std::shared_ptr<IReplicationView> pView = GetDGSView(index).lock())
		{
			const SConnectionId& connId = pView->GetConnectionId();
			const float delta = newScore - oldScore;
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
				"DGS Load Score Updated",
				"name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$ oldScore=$$ newScore=$$ delta=$$",
				STraceScope::GetTraceId(),
				pView->GetProcessName(),
				connId.GetIndex(),
				connId.GetSalt(),
				pView->GetRemoteNetworkNodeId().m_guid,
				index,
				static_cast<unsigned int>(GetDGSState(index)),
				oldScore,
				newScore,
				delta);
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Updating score for an invalid DGS View");
			return;
		}

		AssertPhase(EDGSPhase::Maintenance);
		const EDGSState currentState = GetDGSState(index);
		CRY_ASSERT(currentState > eDS_Unused);
		EDGSState targetState = currentState;

		if (oldScore > newScore)
		{
			if (m_sortedLists[eDS_Working].size() <= 1 && m_sortedLists[eDS_Unused].empty())
			{
				targetState = eDS_Working;
			}
			else
			{
				const float estimatedScore = GetDGSEstimatedScore(index);
				while (targetState != eDS_Underloaded)
				{
					float threshold = 0.0f;
					switch (targetState)
					{
					case eDS_Working:
						threshold = m_config->underloaded_enter.m_value;
						break;
					case eDS_Full:
						threshold = m_config->full_leave.m_value;
						break;
					case eDS_Overloaded:
						threshold = m_config->overloaded_leave.m_value;
						break;
					default:
						break;
					}
					if (estimatedScore >= threshold)
					{
						break;
					}
					const EDGSState next = s_transistionTable[targetState][eS_LoadTooLow];
					if (next == eDS_Invalid)
					{
						CRY_ASSERT_MESSAGE(false, "Undefined transition between two DGS states");
						break;
					}
					targetState = next;
				}
			}
		}
		else if (newScore > oldScore)
		{
			const float estimatedScore = GetDGSEstimatedScore(index);
			while (targetState != eDS_Overloaded)
			{
				float threshold = 0.0f;
				switch (targetState)
				{
				case eDS_Underloaded:
					threshold = m_config->underloaded_leave.m_value;
					break;
				case eDS_Working:
					threshold = m_config->full_enter.m_value;
					break;
				case eDS_Full:
					threshold = m_config->overloaded_enter.m_value;
					break;
				default:
					break;
				}
				if (estimatedScore < threshold)
				{
					break;
				}
				const EDGSState next = s_transistionTable[targetState][eS_LoadTooHigh];
				if (next == eDS_Invalid)
				{
					CRY_ASSERT_MESSAGE(false, "Undefined transition between two DGS states");
					break;
				}
				targetState = next;
			}
		}

		if (currentState == targetState)
		{
			m_sortedListsDirtyFlags[currentState] = true;
		}
		else
		{
			TransitionDGSToState(index, targetState);
		}
	}
}

void CDGSManager::UpdateEstimatedBias(uint16_t index, float bias, bool isDelta)
{
	const float oldScore = GetDGSEstimatedScore(index);
	SDGSEntry& entry = m_dgsData.m_entries[index];
	if (isDelta)
	{
		float current = entry.m_bias.load();
		while (!entry.m_bias.compare_exchange_weak(current, current + bias))
		{
		}
	}
	else
	{
		entry.m_bias.store(bias);
	}

	const float newScore = GetDGSEstimatedScore(index);
	if (std::shared_ptr<IReplicationView> pView = GetDGSView(index).lock())
	{
		const SConnectionId& connId = pView->GetConnectionId();
		const float delta = newScore - oldScore;
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"DGS Bias Updated",
			"name=$$ connection={$$, $$} node_id=$$ index=$$ state=$$ oldBias=$$ newBias=$$ delta=$$ override=$$",
			STraceScope::GetTraceId(),
			pView->GetProcessName(),
			connId.GetIndex(),
			connId.GetSalt(),
			pView->GetRemoteNetworkNodeId().m_guid,
			index,
			static_cast<unsigned int>(GetDGSState(index)),
			oldScore,
			newScore,
			delta,
			isDelta);
		m_sortedListsDirtyFlags[GetDGSState(index)] = true;
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Updating bias for an invalid DGS View");
	}
}

size_t CDGSManager::ComputeNeededDGSCount() const
{
	const size_t withCapacity = m_sortedLists[eDS_Underloaded].size() + m_sortedLists[eDS_Working].size();
	const size_t minUnused = static_cast<size_t>(std::max(m_config->unused_min.m_value, (withCapacity == 0) ? 1 : 0));
	const size_t noCapacity = m_sortedLists[eDS_Full].size() + m_sortedLists[eDS_Overloaded].size() + m_sortedLists[eDS_Retiring].size();
	size_t needed = withCapacity + noCapacity + minUnused;

	const size_t fleetMin = static_cast<size_t>(m_config->fleet_min.m_value);
	const size_t fleetMax = static_cast<size_t>(m_config->fleet_max.m_value);
	size_t upperLimit = (m_maxDGSCount != 0) ? std::min<size_t>(m_maxDGSCount, fleetMax) : fleetMax;

	if (needed > upperLimit)
	{
		needed = upperLimit;
	}
	if (needed < fleetMin)
	{
		needed = fleetMin;
	}
	return needed;
}

void CDGSManager::UpdateScalingProposal()
{
	AssertPhase(EDGSPhase::Maintenance);

	ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
	if (IShardSupervisorService* pSupervisorService = pServicesInternal->GetShardSupervisorService())
	{
		const size_t numInUseNoCapacity =
			m_sortedLists[eDS_Full].size() + m_sortedLists[eDS_Overloaded].size() + m_sortedLists[eDS_Retiring].size();
		const size_t numInUseWithCapacity =
			m_sortedLists[eDS_Underloaded].size() + m_sortedLists[eDS_Working].size();
		const size_t numReserveNeeded = static_cast<size_t>(std::max(m_config->unused_min.m_value, (numInUseWithCapacity == 0) ? 1 : 0));

		const size_t lowerLimit = static_cast<size_t>(m_config->fleet_min.m_value);
		const size_t fleetMax = static_cast<size_t>(m_config->fleet_max.m_value);
		const size_t upperLimit = (m_maxDGSCount != 0) ? std::min<size_t>(m_maxDGSCount, fleetMax) : fleetMax;

		size_t proposalNumber = numInUseNoCapacity + numInUseWithCapacity + numReserveNeeded;
		if (proposalNumber > upperLimit)
		{
			proposalNumber = upperLimit;
		}
		if (proposalNumber < lowerLimit)
		{
			proposalNumber = lowerLimit;
		}

		CRY_ASSERT(proposalNumber <= static_cast<size_t>(std::numeric_limits<int>::max()));

		eastl::vector<SUnitRequest, eastl::allocator> scalingProposal;
		SUnitRequest unitRequest;
		unitRequest.numUnits = static_cast<int>(proposalNumber);
		unitRequest.scalingLabel = "";
		scalingProposal.push_back(unitRequest);

		pSupervisorService->UpdateScalingProposal(scalingProposal);

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110) },
			"Updated Scaling Proposal",
			"requested=$$ withCapacity=$$ noCapacity=$$ reserve=$$ lowerLimit=$$ upperLimit=$$",
			STraceScope::GetTraceId(),
			proposalNumber,
			numInUseWithCapacity,
			numInUseNoCapacity,
			numReserveNeeded,
			lowerLimit,
			upperLimit);
	}
}

void CDGSManager::SortListByLowestLoad(std::vector<uint16_t>& list)
{
	std::stable_sort(list.begin(), list.end(), [this](uint16_t lhs, uint16_t rhs)
	{
		return GetDGSEstimatedScore(lhs) < GetDGSEstimatedScore(rhs);
	});
}

void CDGSManager::SortListByHighestLoad(std::vector<uint16_t>& list)
{
	std::stable_sort(list.begin(), list.end(), [this](uint16_t lhs, uint16_t rhs)
	{
		return GetDGSEstimatedScore(lhs) > GetDGSEstimatedScore(rhs);
	});
}

bool CDGSManager::HasMinimumDGSCountForAssignment() const
{
	if (m_config->assign_when_all_dgs_connected.m_value <= 0)
	{
		return true;
	}

	const size_t activeCount = m_IdToIndex.size() - m_sortedLists[eDS_Invalid].size() - m_sortedLists[eDS_NotReady].size();
	return activeCount >= ComputeNeededDGSCount();
}
