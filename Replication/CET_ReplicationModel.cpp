#include "StdAfx.h"
#include "CET_ReplicationModel.h"
#include <CryNetwork/IShardSupervisorService.h>

#include <utility>
#include <vector>

#include "NetCVars.h"
#include "Replication/GameContextProxy.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicatedEntityStreamingMetrics.h"
#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationModel.h"
#include "Replication/ReplicationViewEditor.h"
#include "Replication/ReplicationViewEntityGraph.h"
#include "Replication/ReplicationViewGame.h"
#include "Replication/ReplicationViewSaveGame.h"
#include "Replication/TerritoryManager.h"
#include "Replication/TerritoryManagerLegacy.h"

const char* CCET_CreateModelViews::GetName() const
{
	return "CreateModelViews";
}

EProfiledSubsystem CCET_CreateModelViews::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_CreateModelViews::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CGameContextProxy* pGameContextProxy = m_pModel->m_pGameContextProxy.get();
	bool createGameView = false;
	if (pGameContextProxy != nullptr)
	{
		pGameContextProxy->HasContextFlag(EGameStartFlags::eGSF_Client);
		if (pGameContextProxy->HasContextFlag(EGameStartFlags::eGSF_Server))
		{
			createGameView = true;
		}
	}

	const bool createEntityGraphView = gEnv->bOnline && gEnv->bShardPersistence;

	if (createGameView)
	{
		CReplicationViewGame::Create(m_pModel, (m_pModel->m_contextFlags & 1) == 0);
	}

	if (gEnv->bSupportsSaveAndLoad)
	{
		CReplicationViewSaveGame::Create(m_pModel);
	}

	if (gEnv->bEditor)
	{
		std::shared_ptr<CReplicationViewEditor> pEditorView = std::make_shared<CReplicationViewEditor>(m_pModel);
		m_pModel->ChangeSubscription(pEditorView, pEditorView->GetReplicationViewEvents());
		m_pModel->m_pEditorView = pEditorView;
	}

	if (createEntityGraphView)
	{
		SEngineConfigServerMesh& serverMeshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
		if (serverMeshConfig.useEntityGraph)
		{
			std::shared_ptr<CReplicationViewEntityGraph> pEntityGraphView = CReplicationViewEntityGraph::Create(m_pModel);
			m_pModel->ChangeSubscription(pEntityGraphView, pEntityGraphView->GetReplicationViewEvents());
			m_pModel->m_pEntityGraphView = pEntityGraphView;
			pEntityGraphView->ScheduleWriteMessages();
		}
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_ModelWaitForViews::GetName() const
{
	return "ModelWaitForViews";
}

EProfiledSubsystem CCET_ModelWaitForViews::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ModelWaitForViews::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (m_pModel->IsStateSynced(contextState))
	{
		m_pModel->ChangeState(contextState);
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue waitTimeout;
	waitTimeout.SetSeconds(CNetCVars::Get().net_view_solar_system_init_wait_seconds);
	if (runningTime > waitTimeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41001, "%s timed out after %.2f seconds waiting for the necessary views to be in sync with the model", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_InitEntityClassRegistry::GetName() const
{
	return "CCET_InitEntityClassRegistry";
}

EProfiledSubsystem CCET_InitEntityClassRegistry::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(125);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_InitEntityClassRegistry::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (CReplicatedEntityStreamingMetrics::m_sInstance == nullptr)
	{
		CReplicatedEntityStreamingMetrics::m_sInstance = new CReplicatedEntityStreamingMetrics();
	}

	const CigResult<CReplicatedEntityClassRegistry::EStatus, SDisconnectionInfo> status = CReplicatedEntityClassRegistry::m_sInstance.m_status;
	if (!status)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(status.GetError());
	}

	if (status.GetSuccess() == CReplicatedEntityClassRegistry::EStatus::Installed)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (status.GetSuccess() == CReplicatedEntityClassRegistry::EStatus::NotStarted && !CReplicatedEntityClassRegistry::m_sInstance.AsyncFetchEntityClasses())
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_init_entity_class_registry_wait);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(63000, "%s timed out after %.2f seconds waiting for entity class registry to populate", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_CacheSolarSystemStreamingGroupRoots::GetName() const
{
	return "CacheSolarSystemStreamingGroupRoots";
}

EProfiledSubsystem CCET_CacheSolarSystemStreamingGroupRoots::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_CacheSolarSystemStreamingGroupRoots::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	return m_pModel->CacheSolarSystemStreamingGroupRoots(m_bExcludeServerOnly);
}

const char* CCET_ConnectToMesh::GetName() const
{
	return "ConnectToMesh";
}

EProfiledSubsystem CCET_ConnectToMesh::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ConnectToMesh::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (gEnv->bOnline && m_pModel->GetLocalHostType() == EHostType::GameServer)
	{
		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		CRY_ASSERT(pShardSupervisor != nullptr);

		SOutgoingConnectionParams connParams;
		pShardSupervisor->GetOutgoingConnectionParameters(connParams);

		IGameFramework* pGameFramework = gEnv->pGame->GetIGameFramework();
		INetNub* pServerNub = pGameFramework->GetServerNetNub_Deprecated();
		pServerNub->ConnectTo(connParams);
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_SetupTerritories::GetName() const
{
	return "SetupTerritories";
}

EProfiledSubsystem CCET_SetupTerritories::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SetupTerritories::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (!m_setupStarted)
	{
		m_pModel->SetupTerritories();
		m_setupStarted = true;
	}

	bool isEmpty = false;
	if (m_pModel->m_pTerritoryManagerLegacy != nullptr)
	{
		isEmpty = m_pModel->m_pTerritoryManagerLegacy->IsEmpty();
	}
	else if (m_pModel->m_pTerritoryManager != nullptr)
	{
		isEmpty = !m_pModel->m_pTerritoryManager->IsSetupFinished();
	}
	else
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (!isEmpty)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_setup_territories_wait_seconds);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41002, "%s timed out after %.2f seconds waiting for territories setup to finish", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_ShardLoaded::GetName() const
{
	return "LoadingComplete";
}

EProfiledSubsystem CCET_ShardLoaded::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ShardLoaded::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (gEnv->bIsService)
	{
		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		if (pShardSupervisor != nullptr)
		{
			pShardSupervisor->SetLoading(false);
		}
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_SetSupervisorStatus::GetName() const
{
	return "SetSupervisorStatus";
}

EProfiledSubsystem CCET_SetSupervisorStatus::GetSubsystem() const
{
	return PROFILE_NETWORK;
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SetSupervisorStatus::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (gEnv->bIsService)
	{
		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		if (pShardSupervisor != nullptr)
		{
			const char* stateName = SerializedMetaDataEnumLookupFromValue(static_cast<int64_t>(m_state), SSerializedMetaData<EContextViewState>::nameMap, static_cast<size_t>(eCVS_NUM_STATES));
			pShardSupervisor->SetStatus(CryStringT<char>(stateName));
		}
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_WaitForSolarSystem::GetName() const
{
	return "WaitForSolarSystem";
}

EProfiledSubsystem CCET_WaitForSolarSystem::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(33);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_WaitForSolarSystem::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	std::vector<EntityId> solarSystemRoots;
	if (m_pModel->GatherSolarSystemRoots(solarSystemRoots))
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_solar_system_wait_seconds);
	if (runningTime > timeout)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41003, "%s timed out after %.2f seconds waiting for a solar system entity to exist", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}
