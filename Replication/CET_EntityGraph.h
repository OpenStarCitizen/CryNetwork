#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

#include <CryCore/CigServices/CFuture.h>
#include <CryCore/Error/CigError.h>
#include <CryCore/SmartPtr.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/TimeValue.h>

class CContextEstablisher;
class CFunctorQueue;
class CReplicationViewEntityGraph;
enum class EContextViewState : uint8_t;

class CCET_SeedShardAndWaitForActivation : public IContextEstablishTask
{
public:
	enum class EState : int
	{
		Initial = 0,
		WaitingForResult = 1,
		FinishedSuccessful = 2,
		FinishedWithError = 3
	};

	explicit CCET_SeedShardAndWaitForActivation(CReplicationViewEntityGraph* pView)
		: m_pView(pView)
		, m_state(EState::Initial)
		, m_error()
		, m_shardSeedingRequestHandle()
		, m_disabledTimeout()
	{
		CRY_ASSERT(m_pView != nullptr);
	}
	virtual ~CCET_SeedShardAndWaitForActivation() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationViewEntityGraph* m_pView;
	std::atomic<EState> m_state;
	CigError m_error;
	CFutureHandle m_shardSeedingRequestHandle;
	SContextEstablisherTimeoutDisabler m_disabledTimeout;
};

class CCET_QueryEntityClassRegistry : public IContextEstablishTask
{
public:
	CCET_QueryEntityClassRegistry() = default;
	virtual ~CCET_QueryEntityClassRegistry() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;
};

class CCET_PullRootUnstreamables : public IContextEstablishTask
{
public:
	explicit CCET_PullRootUnstreamables(CReplicationViewEntityGraph* pView)
		: m_pView(pView)
		, m_bStartup(true)
		, m_result(CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy))
	{
		CRY_ASSERT(m_pView != nullptr);
	}
	virtual ~CCET_PullRootUnstreamables() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationViewEntityGraph* m_pView;
	bool m_bStartup;
	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> m_result;
};

class CCET_PullStreamableEntities : public IContextEstablishTask
{
public:
	explicit CCET_PullStreamableEntities(CReplicationViewEntityGraph* pView)
		: m_pView(pView)
		, m_bStartup(true)
		, m_systemRoots()
		, m_results()
		, m_pQueue(std::make_shared<CFunctorQueue>("pullStreamableEntities"))
	{
		CRY_ASSERT(m_pView != nullptr);
	}
	virtual ~CCET_PullStreamableEntities() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationViewEntityGraph* m_pView;
	bool m_bStartup;
	std::vector<EntityId> m_systemRoots;
	std::vector<CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>> m_results;
	std::shared_ptr<CFunctorQueue> m_pQueue;
};

class CCET_CreateActivationListener : public IContextEstablishTask
{
public:
	explicit CCET_CreateActivationListener(CReplicationViewEntityGraph* pView)
		: m_pView(pView)
	{
		CRY_ASSERT(m_pView != nullptr);
	}
	virtual ~CCET_CreateActivationListener() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationViewEntityGraph* m_pView;
};

class CCET_FetchDatabaseVersion : public IContextEstablishTask
{
public:
	enum class EState : int
	{
		Initial = 0,
		WaitingForResult = 1,
		FinishedSuccessful = 2,
		FinishedWithError = 3
	};

	CCET_FetchDatabaseVersion()
		: m_state(EState::Initial)
		, m_error()
		, m_futureHandle()
	{
	}
	virtual ~CCET_FetchDatabaseVersion() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	std::atomic<EState> m_state;
	CigError m_error;
	CFutureHandle m_futureHandle;
};

void AddFetchDatabaseVersion(CContextEstablisher* pEst, EContextViewState state);
