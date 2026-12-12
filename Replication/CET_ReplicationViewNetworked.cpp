#include "StdAfx.h"
#include <CryNetwork/IShardSupervisorService.h>
#include "CET_ReplicationViewNetworked.h"
#include "ContextEstablisher.h"
#include "IReplicationView.h"
#include "ReplicationViewNetworked.h"
#include "ReplicationModel.h"
#include "ReplicatedEntity.h"
#include "Replication/Services/SpawnResolutionClient.h"
#include "DGSManager.h"
#include "TerritoryManagerLegacy.h"
#include "../Gateway/NetChannel.h"
#include "../NetCVars.h"
#include "../Network.h"

#include <CryCore/TempAllocator.h>
#include <CrySystem/IConsole.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CigServices/ICIGServices.h>
#include <CigServices/IEntityDocumentService.h>
#include <CigServices/CigErrorClassification.h>

namespace
{
bool HasNonZeroTraceId(const STraceId& traceId)
{
	for (size_t i = 0; i < 16; ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			return true;
		}
	}
	return false;
}
}

const char* CCET_WaitForConnectionEstablished::GetName()
{
	return "WaitForConnectionEstablished";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_WaitForConnectionEstablished::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CNetChannel* pChannel = m_pView->m_pChannel;
	if (pChannel == nullptr)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41015, "%s", "Missing net channel"));
	}

	if (pChannel->IsConnectionEstablished())
	{
		m_pView->ScheduleSendData();
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_NotifyConnectionEstablished::GetName()
{
	return "NotifyConnectionEstablished";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_NotifyConnectionEstablished::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CigOptionalErrorResult<SDisconnectionInfo> connectResult = m_pModel->OnViewConnected(m_pView->shared_from_this());
	if (!connectResult)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(std::move(connectResult.GetError()));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_SendGameHashesForCheck::GetName()
{
	return "SendGameHashesForCheck";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SendGameHashesForCheck::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!m_pView->IsDying())
	{
		gEnv->pSystem->GetFileVersion();
		const SGameHashValues hashValues = CNetwork::Get()->GetGameVersion();
		m_pView->QueueNetMsg(CGameDataHashesMsg(hashValues), CigFixedSizeFunction<24, 0, void(bool)>());
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_SendProcessInfo::GetName()
{
	return "CCET_SendProcessInfo";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SendProcessInfo::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const eastl::string_view processName = gEnv != nullptr ? eastl::string_view(gEnv->szApplicationName) : eastl::string_view();
	m_pView->SendProcessInfo(processName);
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_ShareGameContextInfo::GetName()
{
	return "ShareGameContextInfo";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ShareGameContextInfo::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const char* szMapName = nullptr;
	const char* szGameRules = nullptr;

	ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
	if (IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService())
	{
		szMapName = pShardSupervisor->GetMapName();
		szGameRules = pShardSupervisor->GetGameMode();
	}

	if (szMapName == nullptr)
	{
		if (ICVar* pMegaMapVar = gEnv->pConsole->GetCVar("sv_megamapinstance"))
		{
			szMapName = pMegaMapVar->GetString();
		}
		if (szMapName == nullptr)
		{
			if (ICVar* pMapVar = gEnv->pConsole->GetCVar("sv_map"))
			{
				szMapName = pMapVar->GetString();
			}
		}
	}

	if (szGameRules == nullptr)
	{
		if (ICVar* pGameRulesVar = gEnv->pConsole->GetCVar("sv_gamerules"))
		{
			szGameRules = pGameRulesVar->GetString();
		}
	}

	if (szMapName == nullptr || szGameRules == nullptr)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41016, "Game map name or mode not set <%s> <%s>", szMapName, szGameRules));
	}

	m_pView->SendGameContextInfo(szMapName, szGameRules);
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_ShareShardInfo::GetName()
{
	return "ShareShardInfo";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ShareShardInfo::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_pView->SendShardInfo();
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_WaitForShardInfo::GetName()
{
	return "WaitForShardInfo";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_WaitForShardInfo::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const CTimeValue timeoutSeconds(CNetCVars::Get().net_shard_info_wait);
	if (runningTime > timeoutSeconds)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41017, "%s timed out after %.2f seconds waiting for shard information", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	if (gEnv->pSystem->IsConnectedToShard())
	{
		const char* szShardId = gEnv->GetShardId();
		CRY_ASSERT(szShardId != nullptr && szShardId[0] != '\0');
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_NotifyServerReady::GetName()
{
	return "NotifyServerReady";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_NotifyServerReady::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
	if (IDedicatedServerService* pDedicatedServerService = pServicesInternal->GetDedicatedServerService())
	{
		pDedicatedServerService->NotifyServerReady();
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_SendExistingPlayerAuthority::GetName()
{
	return "SendExistingPlayerAuthority";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SendExistingPlayerAuthority::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const CigPODWeakPtr<const CReplicatedEntity> pPlayerEntity = m_pModel->ExternalGetReplicatedEntity(m_pView->m_connectionInfo.m_playerGEID);
	if (pPlayerEntity.IsValid())
	{
		const std::shared_ptr<IReplicationView> pAuthorityView = pPlayerEntity->m_authority.lock();
		if (pAuthorityView != nullptr)
		{
			m_pView->SendDebugAuthorityChangeInfo(eastl::basic_string_view<char>(pAuthorityView->GetProcessName()));
		}
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_RequestESSBindings::GetName()
{
	return "RequestESSBindings";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_RequestESSBindings::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(GetSubsystem());

	m_pView->GetReplicationModel()->OnClientReadyToRequestESSBindings(m_pView->m_connectionInfo.m_playerGEID);
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

const char* CCET_RequestPlayerLocation::GetName()
{
	return "RequestPlayerLocation";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_RequestPlayerLocation::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (!*m_pReceivedServiceReply)
	{
		const CTimeValue timeoutSeconds(CNetCVars::Get().net_document_service_wait);
		if (runningTime > timeoutSeconds)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(62000, "%s timed out after %.2f seconds waiting for document service", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
		}

		const float elapsedSinceLastRequest = static_cast<float>((gEnv->pTimer->GetAsyncTime() - m_lastQueryTimestamp).GetSecondsAsDouble());
		if (elapsedSinceLastRequest < CNetCVars::Get().net_document_service_retry_delay)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
		}

		if (m_retryCount > static_cast<unsigned int>(CNetCVars::Get().net_document_service_retries))
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(
					62001,
					"All Entity Document Service retries failed for '%s': playerGEID=%llu after %u retries",
					GetName(),
					static_cast<uint64>(m_pUnstowData->m_playerGEID),
					m_retryCount));
		}

		QueryLocations();
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (m_pUnstowData->m_spawnLocationId == 0)
	{
		if (CNetCVars::Get().net_use_persistent_instanced_interior_spawning != 0 && !m_pUnstowData->m_bIsDoingTutorial)
		{
			m_pUnstowData->m_bCanUnstowInstancedInterior = true;
		}

		if (m_pUnstowData->m_homeLocationId == 0)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(
					62002,
					"Entity Document Service query failed for '%s': playerGEID=%llu after %u retries",
					GetName(),
					static_cast<uint64>(m_pUnstowData->m_playerGEID),
					m_retryCount));
		}

		m_pUnstowData->m_spawnLocationId = m_pUnstowData->m_homeLocationId;
		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
			"Request Player Location",
			"Player ($$) Using Home Location as Spawn Location",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", m_pUnstowData->m_playerGEID),
			cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("HomeLocationId", m_pUnstowData->m_homeLocationId));
	}
	else if (CNetCVars::Get().net_use_persistent_instanced_interior_spawning != 0 &&
		m_pUnstowData->m_spawnLocationId == m_pUnstowData->m_homeLocationId &&
		!m_pUnstowData->m_bIsDoingTutorial)
	{
		m_pUnstowData->m_bCanUnstowInstancedInterior = true;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
		"Request Player Location",
		"Player ($$) Spawn Location set to $$. Home Location $$",
		cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", m_pUnstowData->m_playerGEID),
		cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("SpawnLocationId", m_pUnstowData->m_spawnLocationId),
		cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("HomeLocationId", m_pUnstowData->m_homeLocationId));

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void CCET_RequestPlayerLocation::QueryLocations()
{
	CRY_ASSERT(m_pUnstowData->m_playerGEID != INVALID_ENTITYID);

	std::vector<IEntityDocumentService::SDocumentQuery, TempAllocator<IEntityDocumentService::SDocumentQuery>> queries;

	IEntityDocumentService::SDocumentQuery spawnQuery;
	spawnQuery.documentClass = EEntityDocumentClass::player_spawn_location;
	spawnQuery.entityId = m_pUnstowData->m_playerGEID;
	queries.push_back(spawnQuery);

	IEntityDocumentService::SDocumentQuery homeQuery;
	homeQuery.documentClass = EEntityDocumentClass::player_home_location;
	homeQuery.entityId = m_pUnstowData->m_playerGEID;
	queries.push_back(homeQuery);

	IEntityDocumentService::SDocumentQuery tutorialQuery;
	tutorialQuery.documentClass = EEntityDocumentClass::player_tutorial;
	tutorialQuery.entityId = m_pUnstowData->m_playerGEID;
	queries.push_back(tutorialQuery);

	ICIGServicesExternal* pServicesExternal = gEnv->pCIGServices->GetExternal();
	IEntityDocumentService* pDocumentService = pServicesExternal->GetEntityDocumentService();

	std::weak_ptr<SPlayerUnstowData> pWeakUnstowData(m_pUnstowData);
	std::weak_ptr<bool> pWeakReceivedServiceReply(m_pReceivedServiceReply);

	CFuture<CigResult<std::vector<std::shared_ptr<IEntityDocument>>, CigError>> queryFuture =
		pDocumentService->QueryDocuments(queries, 125);

	CFutureHandle handle = queryFuture.OnResolved([pWeakUnstowData, pWeakReceivedServiceReply](CigResult<std::vector<std::shared_ptr<IEntityDocument>>, CigError>&& result)
	{
		const std::shared_ptr<SPlayerUnstowData> pUnstowData = pWeakUnstowData.lock();
		if (pUnstowData == nullptr)
		{
			return;
		}

		const std::shared_ptr<bool> pReceivedServiceReply = pWeakReceivedServiceReply.lock();
		if (pReceivedServiceReply == nullptr || *pReceivedServiceReply)
		{
			return;
		}

		if (!result)
		{
			const CigError& err = result.GetError();
			const EErrorHandling handling = CigErrorClassification::GetSuggestedHandling(err.m_status.code_);
			if (handling != EErrorHandling::Retryable && handling != EErrorHandling::ConnectionRetryable)
			{
				*pReceivedServiceReply = true;
			}
			return;
		}

		const std::vector<std::shared_ptr<IEntityDocument>>& documents = result.GetSuccess();
		if (documents.empty())
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
				"Request Player Location",
				"Player ($$) doesn't have a Home Location document",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", pUnstowData->m_playerGEID));
			return;
		}

		for (std::vector<std::shared_ptr<IEntityDocument>>::const_iterator it = documents.begin(); it != documents.end(); ++it)
		{
			const std::shared_ptr<IEntityDocument>& pDoc = *it;
			if (pDoc->documentClass == EEntityDocumentClass::player_home_location)
			{
				const SPlayerHomeLocationDocument* pHomeDoc = static_cast<const SPlayerHomeLocationDocument*>(pDoc.get());
				pUnstowData->m_homeLocationId = pHomeDoc->m_locationId;
				if (pUnstowData->m_homeLocationId == 0)
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
						"Request Player Location",
						"Player ($$) Home Location document contains invalid data. Home Location $$",
						cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", pUnstowData->m_playerGEID),
						cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("HomeLocationId", pUnstowData->m_homeLocationId));
				}
			}

			if (pDoc->documentClass == EEntityDocumentClass::player_spawn_location)
			{
				const SPlayerSpawnLocationDocument* pSpawnDoc = static_cast<const SPlayerSpawnLocationDocument*>(pDoc.get());
				if (pSpawnDoc->m_fallbackLocationId.has_value())
				{
					pUnstowData->m_spawnLocationId = pSpawnDoc->m_fallbackLocationId.value();
					if (pUnstowData->m_spawnLocationId == 0)
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
							"Request Player Location",
							"Player ($$) Spawn Location document contains invalid data. Spawn Location $$",
							cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", pUnstowData->m_playerGEID),
							cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("SpawnLocationId", pUnstowData->m_spawnLocationId));
					}
				}
				else if (pSpawnDoc->m_hasLogoutLocation)
				{
					pUnstowData->m_stowedParentEntityId = pSpawnDoc->m_logoutParentEntityId;
					pUnstowData->m_stowedParentInventoryId = pSpawnDoc->m_logoutParentInventoryId;
					pUnstowData->m_stowedParentParentSuperGUID = pSpawnDoc->m_logoutParentParentSuperGUID;
					pUnstowData->m_stowedParentZoneHostSuperGUID = pSpawnDoc->m_logoutParentZoneHostSuperGUID;
					pUnstowData->m_stowedParentTransform = pSpawnDoc->m_logoutTransform;
					pUnstowData->m_spawnLocationId = pSpawnDoc->m_logoutLocationId;
					if (pUnstowData->m_spawnLocationId == 0)
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
							"Request Player Location",
							"Player ($$) Spawn Location document contains invalid data. Logout shard id $$, Logout parent entity id $$, Logout transform $$, Logout zone host id $$, Fallback Location $$",
							cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", pUnstowData->m_playerGEID),
							cig_trace::details::SField_ulong<cigTraceFldDef_LocationId>("SpawnLocationId", pUnstowData->m_spawnLocationId));
					}
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(221), static_cast<ETraceTag>(153) },
						"Request Player Location",
						"Player ($$) Spawn Location document data missing",
						cigTraceFld_entityId<cigTraceFldDef_EntityId>("EntityId", pUnstowData->m_playerGEID));
				}
			}

			if (pDoc->documentClass == EEntityDocumentClass::player_tutorial)
			{
				const SPlayerTutorialDocument* pTutorialDoc = static_cast<const SPlayerTutorialDocument*>(pDoc.get());
				pUnstowData->m_bIsDoingTutorial = pTutorialDoc->m_bIsDoingTutorial;
			}
		}

		*pReceivedServiceReply = true;
	});

	m_lastQueryTimestamp = gEnv->pTimer->GetAsyncTime();
	++m_retryCount;
}

void AddRequestPlayerLocation(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, std::shared_ptr<SPlayerUnstowData> pUnstowData)
{
	pEst->AddTask(state, new CCET_RequestPlayerLocation(pModel, std::move(pUnstowData)));
}

CCET_ResolvePlayerLocation::CCET_ResolvePlayerLocation(CReplicationViewNetworked* pView, IReplicationModel* pModel, std::shared_ptr<SPlayerUnstowData> pUnstowData)
	: m_pView(pView)
	, m_pModel(pModel)
	, m_pUnstowData(std::move(pUnstowData))
	, m_pRequestResult(std::make_shared<SRequestResult>())
{
	m_pRequestResult->m_result.m_resultCode = 64008;

	STraceScope::Push();
	m_traceId = STraceScope::GetTraceId();
	CRY_ASSERT(m_pView != nullptr);
	CRY_ASSERT(m_pModel != nullptr);
	STraceScope::Pop();
}

const char* CCET_ResolvePlayerLocation::GetName()
{
	return "ResolvePlayerLocation";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ResolvePlayerLocation::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const bool pushedTrace = HasNonZeroTraceId(m_traceId);
	if (pushedTrace)
	{
		STraceScope::Push(m_traceId);
	}

	const CTimeValue timeoutSeconds(CNetCVars::Get().net_document_service_wait);
	if (runningTime > timeoutSeconds)
	{
		CSpawnResolutionClient* pSpawnClient = m_pModel->GetSpawnResolutionClient();
		const bool hasActiveRequest = m_locationResolutionRequestId != CryGUID::Null();
		if (pSpawnClient != nullptr && hasActiveRequest)
		{
			if (!m_requestFuture.IsFinished())
			{
				m_requestFuture.Cancel();
			}

			if (!pSpawnClient->CancelResolveLocationAndUnstow(m_locationResolutionRequestId))
			{
				if (pushedTrace)
				{
					STraceScope::Pop();
				}
				return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
					SDisconnectionInfo(
						64009,
						"%s timed out after %.2f seconds waiting for Resolution Service, but there was no active request",
						GetName(),
						static_cast<float>(runningTime.GetSecondsAsDouble())));
			}
		}

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(
				64010,
				"%s timed out after %.2f seconds waiting for Resolution Service",
				GetName(),
				static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	if (!m_pRequestResult->m_sent)
	{
		CSpawnResolutionClient* pSpawnClient = m_pModel->GetSpawnResolutionClient();
		CRY_ASSERT(pSpawnClient != nullptr);

		SSpawnResolutionRequest request;
		gEnv->pSystem->GenerateUUID(request.m_requestId);
		m_locationResolutionRequestId = request.m_requestId;

		CNetChannel* pChannel = m_pView->GetChannel();
		request.m_accountId = pChannel->GetAccountID();
		request.m_playerGEID = m_pUnstowData->m_playerGEID;
		request.m_spawnLocationId = m_pUnstowData->m_spawnLocationId;
		request.m_homeLocationId = m_pUnstowData->m_homeLocationId;
		request.m_playerName = pChannel->GetNickname();
		request.m_stowedParentEntityId = m_pUnstowData->m_stowedParentEntityId;
		request.m_stowedParentInventoryId = m_pUnstowData->m_stowedParentInventoryId;
		request.m_stowedParentParentSuperGUID = m_pUnstowData->m_stowedParentParentSuperGUID;
		request.m_stowedParentZoneHostSuperGUID = m_pUnstowData->m_stowedParentZoneHostSuperGUID;
		request.m_stowedParentTransform = m_pUnstowData->m_stowedParentTransform;
		request.m_traceId = m_traceId;
		request.m_bCanUnstowInstancedInterior = m_pUnstowData->m_bCanUnstowInstancedInterior;

		const SConnectionParams params = pChannel != nullptr ? pChannel->GetConnectionParams() : SConnectionParams();
		if (params.m_additionalInfo.has_value())
		{
			request.m_additionalInfo.m_trackingMetricsId = params.m_additionalInfo->m_trackingMetricsId;
			request.m_additionalInfo.m_rsiBadges = params.m_additionalInfo->m_rsiBadges;
		}

		cigTrace(
			static_cast<ESeverity>(6),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
			"Send Resolve Player Location Request",
			"Sending location resolution request for player. PlayerId[$$] RequestId[$$]",
			request.m_playerGEID,
			request.m_requestId);

		const std::weak_ptr<SRequestResult> pWeakRequestResult(m_pRequestResult);
		const EntityId playerId = m_pUnstowData->m_playerGEID;
		const STraceId capturedTraceId = m_traceId;

		CFuture<SSpawnResolutionResult> future = pSpawnClient->RequestResolveLocationAndUnstow(std::move(request));
		m_requestFuture = future.OnResolved([pWeakRequestResult, playerId, capturedTraceId](SSpawnResolutionResult&& resolutionResult)
		{
			const bool pushedCallbackTrace = HasNonZeroTraceId(capturedTraceId);
			if (pushedCallbackTrace)
			{
				STraceScope::Push(capturedTraceId);
			}

			if (const std::shared_ptr<SRequestResult> pRequestResult = pWeakRequestResult.lock())
			{
				cigTrace(
					static_cast<ESeverity>(6),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
					"Recv Resolve Player Location Result",
					"Received location resolution request for player. PlayerId[$$] Code[$$] ShouldRetry[$$]",
					playerId,
					static_cast<unsigned int>(resolutionResult.m_resultCode),
					resolutionResult.m_shouldRetry);

				pRequestResult->m_result.m_resultCode = resolutionResult.m_resultCode;
				pRequestResult->m_result.m_shouldRetry = resolutionResult.m_shouldRetry;
				pRequestResult->m_done = true;
			}

			if (pushedCallbackTrace)
			{
				STraceScope::Pop();
			}
		});

		m_pRequestResult->m_sent = true;
	}

	if (!m_pRequestResult->m_done)
	{
		if (pushedTrace)
		{
			STraceScope::Pop();
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (m_pRequestResult->m_result.m_resultCode == 64000)
	{
		m_locationResolutionRequestId = CryGUID::Null();
		if (m_pModel->HasReplicatedEntity(m_pUnstowData->m_playerGEID))
		{
			cigTrace(
				static_cast<ESeverity>(6),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
				"Resolve Player Location Complete",
				"Player has been successfully unstowed into the shard. PlayerId[$$]",
				m_pUnstowData->m_playerGEID);

			if (pushedTrace)
			{
				STraceScope::Pop();
			}
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
		}

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	if (m_pRequestResult->m_result.m_resultCode == ESpawnResolutionResultCode::ErrorCanceled)
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
			"Resolve Player Location Cancelled",
			"A Location resolution request was cancelled. PlayerId[$$]",
			m_pUnstowData->m_playerGEID);

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(
				m_pRequestResult->m_result.m_resultCode,
				"Location Resolution Request canceled for '%s': playerGEID=%llu",
				GetName(),
				static_cast<uint64>(m_pUnstowData->m_playerGEID)));
	}

	if (pushedTrace)
	{
		STraceScope::Pop();
	}
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
		SDisconnectionInfo(
			m_pRequestResult->m_result.m_resultCode,
			"Location Resolution Request failed for '%s': playerGEID=%llu",
			GetName(),
			static_cast<uint64>(m_pUnstowData->m_playerGEID)));
}

const char* CCET_VerifyMeshReadyForPlayer::GetName()
{
	return "VerifyMeshReadyForPlayer";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_VerifyMeshReadyForPlayer::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	const int readyState = static_cast<int>(m_pModel->IsMeshReadyForPlayer(m_pView->m_connectionInfo.m_playerGEID));
	if (readyState == 0)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41091, "%s: Player does not exist", GetName()));
	}

	if (readyState == 1)
	{
		const float waitSeconds = CNetCVars::Get().net_verify_mesh_ready_wait_seconds;
		if (!m_warnedUser)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(185), static_cast<ETraceTag>(95) },
				"Mesh Configuration Incomplete",
				"The requested location has not been assigned a DGS. Ensure there are enough DGSs and they are all in-game. See confluence for setup help. Your client will wait for $$ seconds before giving up. This error will not repeat.",
				cig_trace::details::SField_float<cigTraceFldDef_Time>(waitSeconds));
			m_warnedUser = true;
		}

		const CTimeValue timeoutSeconds(waitSeconds);
		if (runningTime < timeoutSeconds)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
		}

		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41090, "%s: The requested location where %s would spawn was not assigned a DGS in time", GetName(), m_pView->GetName()));
	}

	if (readyState == 2)
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(185), static_cast<ETraceTag>(95) },
			"Required Server Down",
			"The DGS that the requested location requires is no longer running. The DGS may have crashed - check services. See confluence for troubleshooting help. Your client will continue connecting and wait for the DGS to come up. This error will not repeat.");
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (readyState == 3)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
		SDisconnectionInfo(41092, "%s: Unexpected ready state", GetName()));
}

const char* CCET_SendSetDebugTerritoryName::GetName()
{
	return "SendSetDebugTerritoryName";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_SendSetDebugTerritoryName::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (m_pView->GetRemoteHostType() != EHostType::GameServer)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	CryStackStringT<char, 512> territoryName;
	CTerritoryManagerLegacy* pTerritoryManager = static_cast<CReplicationModel*>(m_pModel)->m_pTerritoryManagerLegacy.get();
	if (pTerritoryManager == nullptr)
	{
		territoryName = "unassigned";
		m_pView->SendSetDebugTerritoryName(territoryName.c_str());
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	if (pTerritoryManager->GetTerritoryNameForView(m_pView->shared_from_this(), territoryName))
	{
		m_pView->SendSetDebugTerritoryName(territoryName.c_str());
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	const CTimeValue timeoutSeconds(CNetCVars::Get().net_territory_assignment_wait_seconds);
	if (runningTime > timeoutSeconds)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41019, "%s failed because territory assignment has not finished yet", GetName()));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

void AddSendSetDebugTerritoryName(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationViewNetworked* pView)
{
	pEst->AddTask(state, new CCET_SendSetDebugTerritoryName(pModel, pView));
}

const char* CCET_ServerReadyForStreaming::GetName()
{
	return "ServerReadyForStreaming";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ServerReadyForStreaming::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CRY_ASSERT(m_pModel->GetLocalHostType() == EHostType::Replicant);
	CRY_ASSERT(m_pView->GetRemoteHostType() == EHostType::GameServer);

	if (CTerritoryManagerLegacy* pTerritoryManager = static_cast<CReplicationModel*>(m_pModel)->m_pTerritoryManagerLegacy.get())
	{
		pTerritoryManager->OnReadyForStreaming(m_pView->shared_from_this());
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void AddServerReadyForStreaming(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, IReplicationView* pView)
{
	pEst->AddTask(state, new CCET_ServerReadyForStreaming(pModel, pView));
}

const char* CCET_ServerStartupFinished::GetName()
{
	return "ServerStartupFinished";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ServerStartupFinished::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CRY_ASSERT(m_pModel->GetLocalHostType() == EHostType::Replicant);
	CRY_ASSERT(m_pView->GetRemoteHostType() == EHostType::GameServer);

	if (CDGSManager* pDGSManager = static_cast<CReplicationModel*>(m_pModel)->m_pDGSManager.get())
	{
		CigOptionalErrorResult<SDisconnectionInfo> readyResult = pDGSManager->OnDGSReadyForWork(m_pView->shared_from_this());
		if (!readyResult)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(std::move(readyResult.GetError()));
		}
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void AddServerStartupFinished(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, IReplicationView* pView)
{
	pEst->AddTask(state, new CCET_ServerStartupFinished(pModel, pView));
}
