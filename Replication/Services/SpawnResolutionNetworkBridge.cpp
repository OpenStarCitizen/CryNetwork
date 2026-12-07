#include "StdAfx.h"
#include "SpawnResolutionNetworkBridge.h"

#include "Replication/IReplicationView.h"
#include "Replication/ReplicationModel.h"
#include "Replication/Services/SpawnResolutionClient.h"

#include <CryCore/Assert/CigAssert.h>
#include <CryGame/IGame.h>
#include <CryGame/IGameFramework.h>
#include <CryNetwork/INetwork.h>
#include <CryServices/ISpawnResolutionBackend.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Trace/CigTrace.h>

#include <utility>

CSpawnResolutionNetworkBridge::CSpawnResolutionNetworkBridge(CReplicationModel* pModel)
	: m_toGameQueue("spawnResolutionNetworkBridge.toGame")
	, m_pModel(pModel)
{
}

void CSpawnResolutionNetworkBridge::MainThreadTick()
{
	CRY_ASSERT(cigIsMainThread());
	m_toGameQueue.Flush();
}

void CSpawnResolutionNetworkBridge::AddToServiceQueue(SSpawnResolutionRequest&& request, std::weak_ptr<IReplicationView> pWeakSourceView)
{
	const CryGUID requestId = request.m_requestId;
	if (gEnv->pGame == nullptr || gEnv->pGame->GetIGameFramework()->GetISpawnResolutionBackend() == nullptr)
	{
		OnServiceError(requestId, pWeakSourceView);
	}

	m_toGameQueue.Push([requestId, pWeakSourceView, pModel = m_pModel, request = std::move(request)]() mutable
	{
		bool pushedTraceScope = false;
		for (size_t i = 0; i < sizeof(request.m_traceId.uTraceId); ++i)
		{
			if (request.m_traceId.uTraceId[i] != 0)
			{
				pushedTraceScope = true;
				STraceScope::Push(request.m_traceId);
				break;
			}
		}

		if (gEnv->pGame != nullptr)
		{
			if (ISpawnResolutionBackend* pBackend = gEnv->pGame->GetIGameFramework()->GetISpawnResolutionBackend())
			{
				pBackend->RunLocationResolutionRequest(request).OnResolved(
					[requestId, pWeakSourceView, pModel](ESpawnResolutionResultCode&& resultCode)
					{
						pModel->m_functorQueue.Push(
							[resultCode, requestId, pWeakSourceView, pModel]()
							{
								SSpawnResolutionResult result;
								result.m_resultCode = resultCode;
								result.m_shouldRetry = false;

								cigTrace(
									static_cast<ESeverity>(6),
									{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
									"Resolve Player Location Result",
									"A player location request has been completed. Code[$$] ShouldRetry[$$]",
									STraceScope::GetTraceId(),
									static_cast<unsigned int>(result.m_resultCode),
									result.m_shouldRetry);

								if (std::shared_ptr<IReplicationView> pSourceView = pWeakSourceView.lock())
								{
									pSourceView->SendLocationResolutionResult(requestId, std::move(result));
								}
								else if (CSpawnResolutionClient* pClient = pModel->GetSpawnResolutionClient())
								{
									pClient->RecvLocationResolutionResult(std::weak_ptr<IReplicationView>(), requestId, std::move(result));
								}
							});
					}).Detach();
			}
		}

		if (pushedTraceScope)
		{
			STraceScope::Pop();
		}
	});
}

void CSpawnResolutionNetworkBridge::CancelLocationResolutionRequest(const CryGUID& requestId, std::weak_ptr<IReplicationView> pWeakSourceView)
{
	if (gEnv->pGame != nullptr)
	{
		if (ISpawnResolutionBackend* pResolver = gEnv->pGame->GetIGameFramework()->GetISpawnResolutionBackend())
		{
			m_toGameQueue.Push([this, pResolver, requestId]()
			{
				pResolver->CancelLocationResolutionRequest(requestId);
			});
			return;
		}
	}

	OnServiceError(requestId, std::move(pWeakSourceView));
}

void CSpawnResolutionNetworkBridge::OnServiceError(const CryGUID& requestId, std::weak_ptr<IReplicationView> pWeakSourceView)
{
	SSpawnResolutionResult result;
	result.m_resultCode = ESpawnResolutionResultCode::ErrorGeneral;
	result.m_shouldRetry = false;

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
		"Resolve Player Location Failed",
		"A player location request has failed. Code[$$] ShouldRetry[$$]",
		STraceScope::GetTraceId(),
		static_cast<unsigned int>(result.m_resultCode),
		result.m_shouldRetry);

	if (std::shared_ptr<IReplicationView> pSourceView = pWeakSourceView.lock())
	{
		pSourceView->SendLocationResolutionResult(requestId, std::move(result));
	}
	else if (CSpawnResolutionClient* pClient = m_pModel->GetSpawnResolutionClient())
	{
		pClient->RecvLocationResolutionResult(std::weak_ptr<IReplicationView>(), requestId, std::move(result));
	}
}
