#pragma once

#include <cstdint>
#include <map>
#include <memory>

#include <CryCore/SmartPtr.h>
#include <CryCore/String/CryString.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/CigTrace.h>

enum class EContextViewState : uint8_t;
enum class EContextEstablisherTickResult : uint8_t;
class CReplicationView;
struct IContextEstablishTask;
struct ITraceSpan;
struct SDisconnectionInfo;
struct STraceId;

class CContextEstablisher : public IContextEstablisher
{
	friend void AddViewChangeStates(CContextEstablisher* pEst, CReplicationView* pView);
public:
	struct STask
	{
		STask(_smart_ptr<IContextEstablishTask>&& pTask)
			: m_pTask(std::move(pTask))
			, m_numRuns(0)
			, m_disableDefaultTimeOut(false)
			, m_timeStarted(0LL)
			, m_timeNextWarning(0LL)
			, m_timeoutOffset(0LL)
			, m_timeFinished(0LL)
		{
		}

		_smart_ptr<IContextEstablishTask> m_pTask;
		unsigned int m_numRuns;
		bool m_disableDefaultTimeOut;
		CTimeValue m_timeStarted;
		CTimeValue m_timeNextWarning;
		CTimeValue m_timeoutOffset;
		CTimeValue m_timeFinished;
	};

	CContextEstablisher(CryStringT<char>&& name, const char* pszSessionGuid);

	virtual void AddTask(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask) override;

	void AddTaskAtStart(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask);
	void AddTaskAtStartWithoutTimeOut(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask);

	CigResult<EContextEstablisherTickResult, SDisconnectionInfo> StepTo(EContextViewState state);

	STraceId GetCurrentTraceId() const;

private:
	void Start();
	void TaskTrace(ESeverity severity, const char* eventName, const char* message, CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult) const;
	void DoneTrace(ESeverity severity, const char* eventName) const;
	void GetMapNameAndGameRules(const char** ppMapName, const char** ppGameRulesName) const;

	const CryStringT<char> m_name;
	const CryStringT<char> m_sessionGuid;
	std::multimap<EContextViewState, STask> m_tasks;
	std::multimap<EContextViewState, STask>::iterator m_currentTaskItr;
	std::shared_ptr<ITraceSpan> m_pSpan;
	std::shared_ptr<ITraceSpan> m_pCETSpan;
	unsigned int m_lastBlockingDialogCount;
	bool m_bHasStarted;
	bool m_bStepToBlockedByState;
};

using CContextEstablisherPtr = std::unique_ptr<CContextEstablisher>;
