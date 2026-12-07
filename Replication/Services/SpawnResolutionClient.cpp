#include "StdAfx.h"
#include "SpawnResolutionClient.h"

#include "NetCVars.h"
#include "Replication/IReplicationView.h"
#include "Replication/ReplicationModel.h"
#include "Replication/Services/SpawnResolutionNetworkBridge.h"

#include <CryCore/TempAllocator.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/Trace/CigTrace.h>

#include <vector>

CSpawnResolutionClient::CSpawnResolutionClient(CReplicationModel* pModel, CSpawnResolutionNetworkBridge* pNetworkBridge)
	: m_pNetworkBridge(pNetworkBridge)
	, m_pModel(pModel)
{
}

void CSpawnResolutionClient::NetworkTick()
{
	std::vector<SSpawnResolutionRequest, TempAllocator<SSpawnResolutionRequest>> requestsToSend;
	const CTimeValue currentTime = gEnv->pTimer->GetAsyncTime();

	for (eastl::vector<std::shared_ptr<SActiveResolutionRequest>, eastl::allocator>::iterator it = m_pendingResends.begin();
		it != m_pendingResends.end();)
	{
		std::shared_ptr<SActiveResolutionRequest> pActiveRequest = *it;
		if ((currentTime - pActiveRequest->m_failureStartTime) > pActiveRequest->m_retryRunningTime)
		{
			requestsToSend.push_back(pActiveRequest->m_data);
			it = m_pendingResends.erase(it);
		}
		else
		{
			++it;
		}
	}

	for (SSpawnResolutionRequest& request : requestsToSend)
	{
		if (m_pNetworkBridge != nullptr)
		{
			m_pNetworkBridge->AddToServiceQueue(std::move(request), std::weak_ptr<IReplicationView>());
		}
		else
		{
			SendAndTrackRequest(std::move(request));
		}
	}
}

CFuture<SSpawnResolutionResult> CSpawnResolutionClient::RequestResolveLocationAndUnstow(SSpawnResolutionRequest&& request)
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

	std::pair<CPromise<SSpawnResolutionResult>, CFuture<SSpawnResolutionResult>> promiseFuture =
		future::MakePromise<SSpawnResolutionResult>();

	std::shared_ptr<SActiveResolutionRequest> pActiveRequest = std::make_shared<SActiveResolutionRequest>(
		request,
		std::move(promiseFuture.first),
		gEnv->pTimer->GetAsyncTime());

	m_activeRequests.insert_or_assign(request.m_requestId, std::move(pActiveRequest));

	if (m_pNetworkBridge != nullptr)
	{
		m_pNetworkBridge->AddToServiceQueue(std::move(request), std::weak_ptr<IReplicationView>());
	}
	else
	{
		SendAndTrackRequest(std::move(request));
	}

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}

	return std::move(promiseFuture.second);
}

bool CSpawnResolutionClient::CancelResolveLocationAndUnstow(const CryGUID& requestId)
{
	using ActiveRequestMap = cig::phmap_adapter::node_hash_map<
		CryGUID,
		std::shared_ptr<SActiveResolutionRequest>,
		cig::hash<CryGUID>,
		cig::equal_to<CryGUID>,
		eastl::allocator>;

	ActiveRequestMap::iterator activeIt = m_activeRequests.find(requestId);
	if (activeIt == m_activeRequests.end())
	{
		return false;
	}

	m_activeRequests.erase(activeIt);

	if (m_pNetworkBridge == nullptr)
	{
		using RequestViewLookupMap = cig::phmap_adapter::node_hash_map<
			CryGUID,
			std::weak_ptr<IReplicationView>,
			cig::hash<CryGUID>,
			cig::equal_to<CryGUID>,
			eastl::allocator>;

		RequestViewLookupMap::iterator lookupIt = m_requestViewLookup.find(requestId);
		if (lookupIt == m_requestViewLookup.end())
		{
			return true;
		}

		if (std::shared_ptr<IReplicationView> pView = lookupIt->second.lock())
		{
			pView->SendLocationResolutionCancellation(requestId);
			return true;
		}

		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(185), static_cast<ETraceTag>(113) },
			"Spawn Resolution Cancellation (Invalid View)",
			"An attempt to cancel a spawn resoluton request has failed as the view has expired",
			STraceScope::GetTraceId());

		return false;
	}

	m_pNetworkBridge->CancelLocationResolutionRequest(requestId, std::weak_ptr<IReplicationView>());
	return true;
}

void CSpawnResolutionClient::SendAndTrackRequest(SSpawnResolutionRequest&& request)
{
	const CryGUID requestId = request.m_requestId;
	std::weak_ptr<IReplicationView> pTargetView = m_pModel->SendLocationResolutionRequest(request);
	if (!pTargetView.expired())
	{
		m_inflightRequestIdsByView[pTargetView].insert(requestId);
		m_requestViewLookup.emplace(requestId, pTargetView);
	}
	else
	{
		SSpawnResolutionResult result;
		result.m_resultCode = ESpawnResolutionResultCode::ErrorGeneral;
		result.m_shouldRetry = true;
		RecvLocationResolutionResult(std::weak_ptr<IReplicationView>(), requestId, std::move(result));
	}
}

void CSpawnResolutionClient::NotifyServerViewRemoval(std::weak_ptr<IReplicationView> pView)
{
	using InflightByViewMap = eastl::map<
		std::weak_ptr<IReplicationView>,
		eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>>,
		std::owner_less<std::weak_ptr<IReplicationView>>,
		eastl::allocator>;

	InflightByViewMap::iterator viewIt = m_inflightRequestIdsByView.find(pView);
	if (viewIt != m_inflightRequestIdsByView.end())
	{
		for (const CryGUID& requestId : viewIt->second)
		{
			m_requestViewLookup.erase(requestId);

			SSpawnResolutionResult result;
			result.m_resultCode = ESpawnResolutionResultCode::ErrorGeneral;
			result.m_shouldRetry = true;
			RecvLocationResolutionResult(pView, requestId, std::move(result));
		}

		m_inflightRequestIdsByView.erase(viewIt);
	}
}

void CSpawnResolutionClient::RecvLocationResolutionResult(
	std::weak_ptr<IReplicationView> pSourceView,
	const CryGUID& requestId,
	SSpawnResolutionResult&& result)
{
	using ActiveRequestMap = cig::phmap_adapter::node_hash_map<
		CryGUID,
		std::shared_ptr<SActiveResolutionRequest>,
		cig::hash<CryGUID>,
		cig::equal_to<CryGUID>,
		eastl::allocator>;

	ActiveRequestMap::iterator activeIt = m_activeRequests.find(requestId);
	if (activeIt == m_activeRequests.end())
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(185) },
			"Unknown Location Resolution Result",
			"Missing matching promise for request $$",
			STraceScope::GetTraceId(),
			requestId);
		return;
	}

	if (!pSourceView.expired())
	{
		using InflightByViewMap = eastl::map<
			std::weak_ptr<IReplicationView>,
			eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>>,
			std::owner_less<std::weak_ptr<IReplicationView>>,
			eastl::allocator>;

		InflightByViewMap::iterator viewIt = m_inflightRequestIdsByView.find(pSourceView);
		if (viewIt != m_inflightRequestIdsByView.end())
		{
			viewIt->second.erase(requestId);
		}
	}

	if (result.m_resultCode == static_cast<ESpawnResolutionResultCode>(64000) || !result.m_shouldRetry)
	{
		activeIt->second->m_promise.Resolve(std::move(result));
		m_activeRequests.erase(activeIt);
	}
	else
	{
		std::shared_ptr<SActiveResolutionRequest> pActiveRequest = activeIt->second;
		pActiveRequest->m_failureStartTime = gEnv->pTimer->GetAsyncTime();

		const CTimeValue nextBackOff = pActiveRequest->m_retryBackOff[0] + pActiveRequest->m_retryBackOff[1];
		pActiveRequest->m_retryBackOff[pActiveRequest->m_retryBackOffIndex] = nextBackOff;
		pActiveRequest->m_retryBackOffIndex = 1 - pActiveRequest->m_retryBackOffIndex;

		const CTimeValue maxBackOff(static_cast<double>(CNetCVars::Get().net_view_max_location_resolve_backoff_seconds));
		pActiveRequest->m_retryRunningTime = (nextBackOff > maxBackOff) ? maxBackOff : nextBackOff;

		m_pendingResends.push_back(pActiveRequest);
	}
}
