#pragma once

#include <CrySystem/ISystem.h>
#include "Replication/ReplicationDefs.h"

#include <memory>
#include <vector>

class CEditorService final : public ISystemEventListener
{
public:
	CEditorService();
	~CEditorService() override = default;

	void PullEditTimeBinds();

	void OnSystemEvent(ESystemEvent event, UINT_PTR wParam, UINT_PTR lParam) override;
	EProfiledSubsystem GetSystemEventSubSystem() const override { return PROFILE_NETWORK; }

private:
	std::vector<SNetworkBindParams> m_editTimeBindParams;
};

using CEditorServicePtr = std::unique_ptr<CEditorService>;
