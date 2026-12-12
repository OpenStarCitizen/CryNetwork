#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "Replication/Enums/ETerritoryMode.h"
#include "Replication/Structs/SPendingConfig.h"
#include "Replication/Structs/STerritoryCandidate.h"

namespace cig::territory
{
	inline bool IsPlanetOrMoon(uint32_t classCRC, const std::vector<uint32_t>& tags)
	{
		return classCRC == 0x985C9D56u && std::find(tags.begin(), tags.end(), 0x882D3E13u) != tags.end();
	}

	inline bool AcceptHost(ETerritoryMode mode, bool solar, bool planet, bool systemChild)
	{
		switch (mode)
		{
		case ETerritoryMode::SolarSystems:
			return solar;
		case ETerritoryMode::SystemChildUnstreamableZoneHosts:
			return solar || systemChild;
		case ETerritoryMode::PlanetsAndMoons:
		case ETerritoryMode::Auto:
			return solar || planet;
		default:
			return false;
		}
	}

	class CTerritoryGenerator
	{
	public:
		CTerritoryGenerator(const std::vector<STerritoryCandidate>& roots, float entitiesPerUnit, float maximum,
			float target, double joinDistance, int boxDepth, int octDepth)
			: m_roots(roots)
			, m_entitiesPerUnit(entitiesPerUnit)
			, m_maximum(maximum)
			, m_target(std::round(target * entitiesPerUnit))
			, m_limit(std::round(maximum * entitiesPerUnit))
			, m_joinDistance(joinDistance)
			, m_boxDepth(std::clamp(boxDepth, 0, 8))
			, m_octDepth(std::clamp(octDepth, 0, 14))
		{
		}

		SPendingConfig Generate(const SDGSClaimParams& defaults, bool releaseUnused, bool automatic, bool grids) const
		{
			SPendingConfig config;
			config.groups.resize(m_roots.size());
			std::vector<std::vector<size_t>> children(m_roots.size());
			std::unordered_map<std::string, unsigned int> names;
			for (size_t i = 0; i < m_roots.size(); ++i)
			{
				const STerritoryCandidate& root = m_roots[i];
				config.groups[i].name = root.name;
				if (root.parent < i)
				{
					children[root.parent].push_back(i);
				}
			}
			for (size_t i = 0; i < m_roots.size(); ++i)
			{
				const STerritoryCandidate& root = m_roots[i];
				if (root.parent < i && !root.gridHost && automatic)
				{
					continue;
				}
				const uint16_t parent = root.parent < i ? config.groups[root.parent].territoryIndex : 0xFFFF;
				const uint16_t owner = Create(config, i, parent, names);
				if (owner == 0xFFFF)
				{
					return {};
				}
				if (!automatic || children[i].empty())
				{
					continue;
				}
				if (grids && root.gridHost)
				{
					config.groups[i].grid = MakeGrid(root, children[i]);
					if (config.groups[i].grid)
					{
						config.territories[owner].gridHost = i;
					}
				}
				if (!GroupChildren(config, i, children[i], names))
				{
					return {};
				}
			}
			for (STerritory& territory : config.territories)
			{
				SDGSClaimParams params = defaults;
				if (automatic)
				{
					params.DeriveClaimBiasFromEntityCount(territory.entityCount, m_entitiesPerUnit, m_maximum);
					territory.explicitBias = m_entitiesPerUnit > 0 && m_maximum > 0 && m_maximum <= 1;
				}
				territory.claim = std::make_unique<CDGSClaim>(std::move(params), true);
				territory.releaseViewOnUnused = releaseUnused;
			}
			return config;
		}

	private:
		uint16_t Create(SPendingConfig& config, size_t root, uint16_t parent, std::unordered_map<std::string, unsigned int>& names) const
		{
			if (config.territories.size() >= 0xFFFE)
			{
				return 0xFFFF;
			}
			const uint16_t index = static_cast<uint16_t>(config.territories.size());
			STerritory& territory = config.territories.emplace_back();
			const std::string& base = m_roots[root].name;
			territory.name = base;
			while (!names.emplace(territory.name, 0).second)
			{
				territory.name = base + " " + std::to_string(++names.at(base));
			}
			territory.parent = parent;
			Add(config, root, index);
			return index;
		}

		void Add(SPendingConfig& config, size_t root, uint16_t index) const
		{
			config.groups[root].territoryIndex = index;
			STerritory& territory = config.territories[index];
			territory.groups.push_back(root);
			territory.entityCount += m_roots[root].count;
		}

		std::unique_ptr<CTerritoryGrid> MakeGrid(const STerritoryCandidate& host, const std::vector<size_t>& children) const
		{
			if (host.classCRC == 0x985C9D56u)
			{
				return std::make_unique<CTerritoryGrid>(COctahedralTileGrid<>(m_octDepth));
			}
			if (host.classCRC != 0x479C0D1Du)
			{
				return nullptr;
			}
			const uint32_t width = 1u << m_boxDepth;
			const CBoxGridIndexer::Coordinates dimensions{width, width, 1};
			CBoxGridIndexer::Position sizes{};
			for (size_t axis = 0; axis < 3; ++axis)
			{
				double extent = 0;
				for (size_t child : children)
				{
					const STerritoryCandidate& root = m_roots[child];
					extent = std::max(extent, std::abs(root.position[axis]) + root.radius);
				}
				sizes[axis] = std::max(0.0001, 2 * extent / dimensions[axis]);
			}
			CBoxGridIndexer box;
			if (!box.Initialize(sizes, dimensions))
			{
				return nullptr;
			}
			return std::make_unique<CTerritoryGrid>(box);
		}

		bool GroupChildren(SPendingConfig& config, size_t host, const std::vector<size_t>& children,
			std::unordered_map<std::string, unsigned int>& names) const
		{
			const uint16_t parent = config.groups[host].territoryIndex;
			CTerritoryGrid* grid = config.groups[host].grid.get();
			std::vector<uint16_t> clusters;
			for (size_t child : children)
			{
				const STerritoryCandidate& root = m_roots[child];
				if (root.gridHost)
				{
					continue;
				}
				uint16_t owner = grid ? grid->Resolve(root.position, 0xFFFF) : 0xFFFF;
				if (owner != 0xFFFF)
				{
					Add(config, child, owner);
					continue;
				}
				double best = m_joinDistance;
				for (uint16_t candidate : clusters)
				{
					const STerritory& cluster = config.territories[candidate];
					if (static_cast<double>(cluster.entityCount) >= m_target || static_cast<double>(cluster.entityCount + root.count) > m_limit)
					{
						continue;
					}
					const STerritoryCandidate& seed = m_roots[cluster.groups.front()];
					const double distance = std::hypot(root.position[0] - seed.position[0], root.position[1] - seed.position[1],
						root.position[2] - seed.position[2]) - root.radius - seed.radius;
					if (distance <= best)
					{
						best = distance;
						owner = candidate;
					}
				}
				if (owner == 0xFFFF)
				{
					owner = Create(config, child, parent, names);
					if (owner == 0xFFFF)
					{
						return false;
					}
					clusters.push_back(owner);
				}
				else
				{
					Add(config, child, owner);
				}
				if (grid)
				{
					STerritory& territory = config.territories[owner];
					STerritoryCellClaim cell = grid->GetCell(grid->GetIndex(root.position));
					grid->Claim(cell, owner);
					(grid->Box() ? territory.boxCells : territory.octTiles).push_back(std::move(cell));
					(grid->Box() ? territory.boxHost : territory.octHost) = host;
				}
			}
			return true;
		}

		const std::vector<STerritoryCandidate>& m_roots;
		float m_entitiesPerUnit;
		float m_maximum;
		double m_target;
		double m_limit;
		double m_joinDistance;
		uint32_t m_boxDepth;
		uint32_t m_octDepth;
	};
}
