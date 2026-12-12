#include "StdAfx.h"
#include "CET_EntityGraph.h"
#include <CryNetwork/IShardSupervisorService.h>

#include <cstring>
#include <utility>

#include "NetCVars.h"
#include "Replication/ContextEstablisher.h"
#include "Utils/FunctorQueue.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicationViewEntityGraph.h"
#include "Replication/Services/EntityGraphService.h"

const char* CCET_SeedShardAndWaitForActivation::GetName() const
{
	return "WaitForShardActivation";
}

EProfiledSubsystem CCET_SeedShardAndWaitForActivation::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(125);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SeedShardAndWaitForActivation::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const EState currentState = m_state.load();
	if (currentState == EState::Initial)
	{
		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Waiting for entity-creator: seeding");
		}

		m_state.store(EState::WaitingForResult);
		m_disabledTimeout = SContextEstablisherTimeoutDisabler(true);

		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		CRY_ASSERT(pShardSupervisor != nullptr);

		ISeedingService::SSeedShardRequest seedRequest;
		pShardSupervisor->GetSeedingRequest(seedRequest);

		ISeedingService* pSeedingService = pServicesInternal->GetSeedingService();
		CFuture<CigResult<ISeedingService::SSheedShardResponse, CigError>> future = pSeedingService->SeedShard(seedRequest);
		m_shardSeedingRequestHandle = future.OnResolved([this, pShardSupervisor](CigResult<ISeedingService::SSheedShardResponse, CigError>&& seedResult)
		{
			m_disabledTimeout = SContextEstablisherTimeoutDisabler(false);

			if (seedResult)
			{
				const ISeedingService::SSheedShardResponse& response = seedResult.GetSuccess();
				gEnv->SetShardName(response.shardInfo.name.c_str());
				gEnv->pNetwork->SetGameVersion(response.gameVersion);
				pShardSupervisor->OnShardSeedingSuccess(response.shardInfo.name.c_str());
				m_state.store(EState::FinishedSuccessful);
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(150) },
					"Shard Seeding Failed",
					"Failed to seed shard $$, error: $$",
					cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()),
					seedResult.GetError());

				m_error = seedResult.GetError();
				m_state.store(EState::FinishedWithError);
			}
		});

		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (currentState == EState::FinishedSuccessful)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (currentState == EState::FinishedWithError)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41020, "%s failed after %.2f seconds with error '%s'", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble()), m_error.m_status.error_message().c_str()));
	}

	if (currentState != EState::WaitingForResult)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown value in switch statement");
		m_state.store(EState::WaitingForResult);
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_QueryEntityClassRegistry::GetName() const
{
	return "QueryEntityClassRegistry";
}

EProfiledSubsystem CCET_QueryEntityClassRegistry::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(125);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_QueryEntityClassRegistry::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const CigResult<CReplicatedEntityClassRegistry::EStatus, SDisconnectionInfo> status = CReplicatedEntityClassRegistry::m_sInstance.m_status;
	if (!status)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(status.GetError());
	}

	if (status.GetSuccess() == CReplicatedEntityClassRegistry::EStatus::Installed)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (status.GetSuccess() == CReplicatedEntityClassRegistry::EStatus::NotStarted && !CReplicatedEntityClassRegistry::m_sInstance.QueryEntityClassService())
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_query_entity_class_registry_wait);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(63002, "%s timed out after %.2f seconds waiting for entity class service query", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_PullRootUnstreamables::GetName() const
{
	return "PullRootUnstreamables";
}

EProfiledSubsystem CCET_PullRootUnstreamables::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_PullRootUnstreamables::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!gEnv->bShardPersistence)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (m_bStartup)
	{
		m_pView->PullRootUnstreamables(m_result);
		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Waiting for universe root unstreamables");
		}
		m_bStartup = false;
	}

	if (!m_result)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(m_result.GetError());
	}

	if (m_result.GetSuccess() == IContextEstablishTask::EResult::Finished)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_entity_graph_query_universe_unstreamables_deadline);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41023, "%s timed out after %.2f seconds waiting for root unstreamables", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_PullStreamableEntities::GetName() const
{
	return "pullStreamableEntities";
}

EProfiledSubsystem CCET_PullStreamableEntities::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_PullStreamableEntities::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_bStartup)
	{
		CRY_ASSERT(gEnv->IsDedicated());

		if (!m_pView->GetReplicationModel()->GatherSolarSystemRoots(m_systemRoots))
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(41021, "%s", "GatherSolarSystemRoots failed"));
		}

		m_results.resize(m_systemRoots.size(), CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy));
		for (size_t i = 0; i < m_systemRoots.size(); ++i)
		{
			const EntityId rootId = m_systemRoots[i];
			CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& slotResult = m_results[i];
			m_pQueue->Enqueue([this, rootId, &slotResult]()
			{
				std::vector<EntityId> singleRoot;
				singleRoot.push_back(rootId);
				m_pView->PullZoneHosts(singleRoot, slotResult);
			});
		}

		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Waiting streamable entities");
		}
		m_bStartup = false;
	}
	else
	{
		const int activeQueries = m_pView->GetEntityGraphService()->GetActiveGrpcQueryCount();
		const int flushLimit = CNetCVars::Get().net_entity_graph_query_zone_flush_limit - activeQueries;
		if (flushLimit > 0)
		{
			m_pQueue->FlushWithLimit(flushLimit);
		}

		bool allFinished = true;
		for (const CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& entryResult : m_results)
		{
			if (!entryResult)
			{
				return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
					SDisconnectionInfo(41022, "%s", "At least one of the PullZoneHosts queries failed"));
			}
			if (entryResult.GetSuccess() == IContextEstablishTask::EResult::Busy)
			{
				allFinished = false;
				break;
			}
		}

		if (allFinished)
		{
			CRY_ASSERT(m_pQueue->Empty());
			if (gEnv->pDevTools != nullptr)
			{
				gEnv->pDevTools->GetUniverseTools()->SetStatus(2, "Replication Layer Loading Complete");
			}
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
		}
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_streamable_entities_wait);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41023, "%s timed out after %.2f seconds waiting for streamable entities", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	if (gEnv->pDevTools != nullptr)
	{
		gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Waiting for streamable entities");
	}
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_CreateActivationListener::GetName() const
{
	return "CreateActivationListener";
}

EProfiledSubsystem CCET_CreateActivationListener::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_CreateActivationListener::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (gEnv->bShardPersistence && !gEnv->bClient)
	{
		if (m_pView->GetEntityGraphService()->HasActivationListener())
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(41024, "%s", "Failed at creating activation listener"));
		}

		m_pView->CreateActivationListener();
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_FetchDatabaseVersion::GetName() const
{
	return "FetchDatabaseVersion";
}

EProfiledSubsystem CCET_FetchDatabaseVersion::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(125);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_FetchDatabaseVersion::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const EState currentState = m_state.load();
	if (currentState == EState::Initial)
	{
		ICIGServicesExternal* pServicesExternal = gEnv->pCIGServices->GetExternal();
		IEntityGraphClientService* pEntityGraph = pServicesExternal != nullptr ? pServicesExternal->GetEntityGraphService() : nullptr;
		if (pEntityGraph == nullptr)
		{
			CRY_ASSERT(pEntityGraph != nullptr);
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(50), static_cast<ETraceTag>(150), static_cast<ETraceTag>(153) },
				"FetchDatabaseVersion Failed",
				"Failed with Error: No Entity Graph");
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(67001, "%s", "Failed to fetch database version with Error: No Entity Graph"));
		}

		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Seed Global NameTables");
		}
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(223), static_cast<ETraceTag>(50), static_cast<ETraceTag>(150), static_cast<ETraceTag>(153) },
			"FetchDatabaseVersion",
			"Fetching current Database Version");

		m_state.store(EState::WaitingForResult);
		CFuture<CigResult<CryStringT<char>, CigError>> future = pEntityGraph->FetchDatabaseVersion(40);
		m_futureHandle = future.OnResolved([this](CigResult<CryStringT<char>, CigError>&& result)
		{
			if (result)
			{
				gEnv->pSystem->SetDatabaseVersion(result.GetSuccess().c_str());
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(223), static_cast<ETraceTag>(50), static_cast<ETraceTag>(153) },
					"FetchDatabaseVersion",
					"Database version: $$",
					cigTraceFld_text<cigTraceFldDef_VersionString>(result.GetSuccess().c_str()));
				m_state.store(EState::FinishedSuccessful);
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(2),
					{ static_cast<ETraceTag>(223), static_cast<ETraceTag>(50), static_cast<ETraceTag>(153) },
					"FetchDatabaseVersion",
					"'Database version failed with error: $$",
					result.GetError());
				m_error = result.GetError();
				m_state.store(EState::FinishedWithError);
			}
		});

		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (currentState == EState::WaitingForResult)
	{
		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Waiting to fetch database version");
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (currentState == EState::FinishedSuccessful)
	{
		if (gEnv->pDevTools != nullptr)
		{
			gEnv->pDevTools->GetUniverseTools()->SetStatus(1, "Fetched database version successfully");
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(50), static_cast<ETraceTag>(153) },
		"FetchDatabaseVersion Failed",
		"Failed with Error: $$",
		m_error);

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
		SDisconnectionInfo(67001, "Failed to fetch database version with Error: %s", m_error.m_status.error_message().c_str()));
}

void AddFetchDatabaseVersion(CContextEstablisher* pEst, EContextViewState state)
{
	pEst->AddTask(state, new CCET_FetchDatabaseVersion());
}
