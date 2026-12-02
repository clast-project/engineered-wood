// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

public sealed partial record TableCommit
{
    /// <summary>
    /// <para>The commit that takes a table from <paramref name="current"/> to <paramref name="updated"/>: the updates
    /// Iceberg Java 1.12 sends for the same change, and the requirements its REST client derives from them
    /// (<c>UpdateRequirements.forUpdateTable</c>, or <c>[assert-create]</c> when <paramref name="current"/> is
    /// <see langword="null"/>). <see cref="Apply(TableMetadata?, string?)"/> of the result on
    /// <paramref name="current"/> gives <paramref name="updated"/>, apart from what the server derives itself: the
    /// metadata and snapshot logs, <c>last-updated-ms</c>, <c>last-sequence-number</c>, <c>next-row-id</c>, and the
    /// last assigned field and partition ids.</para>
    /// <para>The updates come in this order: the table's uuid and format version; schemas, then specs, then sort
    /// orders, each added (in <paramref name="updated"/>'s order) and then made current, by <c>-1</c> when the
    /// current one is the last added; the location; properties set, then removed; encryption keys added; each new
    /// snapshot in sequence-number order followed by the refs that point at it, then the other refs that changed,
    /// then refs removed; statistics set and removed; snapshots removed (one update each, followed by their
    /// statistics); specs, schemas and encryption keys removed. Refs, properties and statistics follow
    /// <paramref name="updated"/>'s order. A create starts as Java's REST create does: <c>assign-uuid</c>,
    /// <c>upgrade-format-version</c>, then the schema, spec and sort order, each made current or default.</para>
    /// </summary>
    /// <param name="current">The table's metadata before the change, or <see langword="null"/> for a create.</param>
    /// <param name="updated">The metadata after it.</param>
    /// <exception cref="ArgumentException">The change has no Iceberg update: a schema, spec, sort order, snapshot or
    /// encryption key that changed under an id it keeps, a sort order removed, or <c>stats-fields</c> changed.</exception>
    public static TableCommit Diff(TableMetadata? current, TableMetadata updated)
    {
        if (updated is null) throw new ArgumentNullException(nameof(updated));

        var updates = new Differ(current, updated).Run();
        IReadOnlyList<TableRequirement> requirements = current is null
            ? [new TableRequirement.AssertCreate()]
            : RequirementsFor(current, updates);
        return new TableCommit(requirements, updates);
    }

    /// <summary>
    /// Iceberg Java's <c>UpdateRequirements.forUpdateTable</c>: the table's uuid, then for each update what it relies
    /// on, as <paramref name="current"/> holds it. A ref is asserted once, at its first <c>set-snapshot-ref</c>
    /// (absent: <see langword="null"/>); the last assigned field id at the first <c>add-schema</c>, the last assigned
    /// partition id at the first <c>add-spec</c>; the current schema, default spec and default sort order at the
    /// first update that sets or removes them. Removing schemas or specs also asserts every branch but <c>main</c>,
    /// each time.
    /// </summary>
    internal static List<TableRequirement> RequirementsFor(TableMetadata current, IEnumerable<TableUpdate> updates)
    {
        var requirements = new List<TableRequirement> { new TableRequirement.AssertTableUuid(current.TableUuid) };
        var changedRefs = new HashSet<string>(StringComparer.Ordinal);
        bool addedSchema = false, setSchemaId = false, addedSpec = false, setSpecId = false, setOrderId = false;

        foreach (var update in updates)
        {
            switch (update)
            {
                case TableUpdate.SetSnapshotRef set:
                    if (changedRefs.Add(set.RefName))
                        requirements.Add(new TableRequirement.AssertRefSnapshotId(
                            set.RefName, TableRequirement.FindRef(current, set.RefName)?.SnapshotId));
                    break;
                case TableUpdate.AddSchema when !addedSchema:
                    requirements.Add(new TableRequirement.AssertLastAssignedFieldId(current.LastColumnId));
                    addedSchema = true;
                    break;
                case TableUpdate.SetCurrentSchema:
                    CurrentSchema();
                    break;
                case TableUpdate.AddPartitionSpec when !addedSpec:
                    requirements.Add(new TableRequirement.AssertLastAssignedPartitionId(current.LastPartitionId));
                    addedSpec = true;
                    break;
                case TableUpdate.SetDefaultSpec:
                    DefaultSpec();
                    break;
                case TableUpdate.SetDefaultSortOrder when !setOrderId:
                    requirements.Add(new TableRequirement.AssertDefaultSortOrderId(current.DefaultSortOrderId));
                    setOrderId = true;
                    break;
                case TableUpdate.RemovePartitionSpecs:
                    DefaultSpec();
                    Branches();
                    break;
                case TableUpdate.RemoveSchemas:
                    CurrentSchema();
                    Branches();
                    break;
            }
        }

        return requirements;

        void CurrentSchema()
        {
            if (setSchemaId) return;
            requirements.Add(new TableRequirement.AssertCurrentSchemaId(current.CurrentSchemaId));
            setSchemaId = true;
        }

        void DefaultSpec()
        {
            if (setSpecId) return;
            requirements.Add(new TableRequirement.AssertDefaultSpecId(current.DefaultSpecId));
            setSpecId = true;
        }

        void Branches()
        {
            foreach (var (name, reference) in current.Refs)
                if (reference.Type == SnapshotRefType.Branch && name != SnapshotRefs.MainBranch)
                    requirements.Add(new TableRequirement.AssertRefSnapshotId(name, reference.SnapshotId));
        }
    }

    private sealed class Differ(TableMetadata? current, TableMetadata updated)
    {
        private readonly List<TableUpdate> _updates = [];

        public List<TableUpdate> Run()
        {
            if (current is null)
            {
                _updates.Add(new TableUpdate.AssignUuid(updated.TableUuid));
                _updates.Add(new TableUpdate.UpgradeFormatVersion(updated.FormatVersion));
            }
            else
            {
                if (!string.Equals(current.TableUuid, updated.TableUuid, StringComparison.OrdinalIgnoreCase))
                    _updates.Add(new TableUpdate.AssignUuid(updated.TableUuid));
                if (current.FormatVersion != updated.FormatVersion)
                    _updates.Add(new TableUpdate.UpgradeFormatVersion(updated.FormatVersion));
            }

            Schemas();
            Specs();
            SortOrders();
            if (current?.Location != updated.Location)
                _updates.Add(new TableUpdate.SetLocation(updated.Location));
            Properties();
            EncryptionKeys(added: true);
            Snapshots();
            Statistics();
            RemovedSnapshots();
            RemovedSpecsAndSchemas();
            EncryptionKeys(added: false);

            if (current is not null && Json(current.StatsFields) != Json(updated.StatsFields))
                throw Inexpressible("its stats-fields changed");
            return _updates;
        }

        private void Schemas()
        {
            var before = (current?.Schemas ?? []).ToDictionary(s => s.SchemaId);
            int? lastAdded = null;
            foreach (var schema in updated.Schemas)
            {
                if (before.TryGetValue(schema.SchemaId, out var existing))
                {
                    if (!MetadataBuilder.SameSchema(existing, schema))
                        throw Inexpressible($"schema {schema.SchemaId} changed");
                    continue;
                }
                _updates.Add(new TableUpdate.AddSchema(schema));
                lastAdded = schema.SchemaId;
            }

            if (current is null || current.CurrentSchemaId != updated.CurrentSchemaId)
                _updates.Add(new TableUpdate.SetCurrentSchema(
                    updated.CurrentSchemaId == lastAdded ? TableUpdate.LastAdded : updated.CurrentSchemaId));
        }

        private void Specs()
        {
            var before = (current?.PartitionSpecs ?? []).ToDictionary(s => s.SpecId);
            int? lastAdded = null;
            foreach (var spec in updated.PartitionSpecs)
            {
                if (before.TryGetValue(spec.SpecId, out var existing))
                {
                    if (Json(existing) != Json(spec))
                        throw Inexpressible($"partition spec {spec.SpecId} changed");
                    continue;
                }
                _updates.Add(new TableUpdate.AddPartitionSpec(spec));
                lastAdded = spec.SpecId;
            }

            if (current is null || current.DefaultSpecId != updated.DefaultSpecId)
                _updates.Add(new TableUpdate.SetDefaultSpec(
                    updated.DefaultSpecId == lastAdded ? TableUpdate.LastAdded : updated.DefaultSpecId));
        }

        private void SortOrders()
        {
            var before = (current?.SortOrders ?? []).ToDictionary(o => o.OrderId);
            int? lastAdded = null;
            foreach (var order in updated.SortOrders)
            {
                if (before.TryGetValue(order.OrderId, out var existing))
                {
                    if (Json(existing) != Json(order))
                        throw Inexpressible($"sort order {order.OrderId} changed");
                    continue;
                }
                _updates.Add(new TableUpdate.AddSortOrder(order));
                lastAdded = order.OrderId;
            }

            var kept = new HashSet<int>(updated.SortOrders.Select(o => o.OrderId));
            if (before.Keys.Where(id => !kept.Contains(id)).Select(id => (int?)id).FirstOrDefault() is { } removed)
                throw Inexpressible($"sort order {removed} was removed");

            if (current is null || current.DefaultSortOrderId != updated.DefaultSortOrderId)
                _updates.Add(new TableUpdate.SetDefaultSortOrder(
                    updated.DefaultSortOrderId == lastAdded ? TableUpdate.LastAdded : updated.DefaultSortOrderId));
        }

        private void Properties()
        {
            var before = current?.Properties ?? new Dictionary<string, string>();
            var set = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (key, value) in updated.Properties)
                if (!before.TryGetValue(key, out var old) || old != value)
                    set[key] = value;
            if (set.Count > 0)
                _updates.Add(new TableUpdate.SetProperties(set));

            var removed = before.Keys.Where(k => !updated.Properties.ContainsKey(k)).ToList();
            if (removed.Count > 0)
                _updates.Add(new TableUpdate.RemoveProperties(removed));
        }

        private void EncryptionKeys(bool added)
        {
            var before = (current?.EncryptionKeys ?? []).ToDictionary(k => k.KeyId, StringComparer.Ordinal);
            var after = (updated.EncryptionKeys ?? []).ToDictionary(k => k.KeyId, StringComparer.Ordinal);
            if (added)
            {
                foreach (var key in updated.EncryptionKeys ?? [])
                {
                    if (!before.TryGetValue(key.KeyId, out var existing))
                        _updates.Add(new TableUpdate.AddEncryptionKey(key));
                    else if (Json(existing) != Json(key))
                        throw Inexpressible($"encryption key {key.KeyId} changed");
                }
            }
            else
            {
                foreach (var key in current?.EncryptionKeys ?? [])
                    if (!after.ContainsKey(key.KeyId))
                        _updates.Add(new TableUpdate.RemoveEncryptionKey(key.KeyId));
            }
        }

        private void Snapshots()
        {
            var before = (current?.Snapshots ?? []).ToDictionary(s => s.SnapshotId);
            var refsBefore = Refs(current);
            var refsAfter = Refs(updated);
            var set = new HashSet<string>(StringComparer.Ordinal);

            foreach (var snapshot in updated.Snapshots)
                if (before.TryGetValue(snapshot.SnapshotId, out var existing) && Json(existing) != Json(snapshot))
                    throw Inexpressible($"snapshot {snapshot.SnapshotId} changed");

            var added = updated.Snapshots
                .Where(s => !before.ContainsKey(s.SnapshotId))
                .Select((s, i) => (Snapshot: s, Index: i))
                .OrderBy(x => x.Snapshot.SequenceNumber).ThenBy(x => x.Index)
                .Select(x => x.Snapshot);
            foreach (var snapshot in added)
            {
                _updates.Add(new TableUpdate.AddSnapshot(snapshot));
                foreach (var (name, reference) in refsAfter)
                    if (reference.SnapshotId == snapshot.SnapshotId && Changed(name, reference) && set.Add(name))
                        _updates.Add(new TableUpdate.SetSnapshotRef(name, reference));
            }

            foreach (var (name, reference) in refsAfter)
                if (Changed(name, reference) && set.Add(name))
                    _updates.Add(new TableUpdate.SetSnapshotRef(name, reference));

            // A ref to a snapshot this commit removes goes with it (remove-snapshots drops the refs to it).
            var kept = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));
            foreach (var (name, reference) in refsBefore)
                if (!refsAfter.ContainsKey(name) && kept.Contains(reference.SnapshotId))
                    _updates.Add(new TableUpdate.RemoveSnapshotRef(name));

            bool Changed(string name, SnapshotRef reference) =>
                !refsBefore.TryGetValue(name, out var old) || old != reference;
        }

        private void Statistics()
        {
            var kept = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));

            var before = BySnapshot(current?.Statistics, s => s.SnapshotId);
            var after = BySnapshot(updated.Statistics, s => s.SnapshotId);
            foreach (var statistics in after.Values)
                if (!before.TryGetValue(statistics.SnapshotId, out var old) || Json(old) != Json(statistics))
                    _updates.Add(new TableUpdate.SetStatistics(statistics));
            foreach (var id in before.Keys)
                if (!after.ContainsKey(id) && kept.Contains(id))
                    _updates.Add(new TableUpdate.RemoveStatistics(id));

            var partitionBefore = BySnapshot(current?.PartitionStatistics, s => s.SnapshotId);
            var partitionAfter = BySnapshot(updated.PartitionStatistics, s => s.SnapshotId);
            foreach (var statistics in partitionAfter.Values)
                if (!partitionBefore.TryGetValue(statistics.SnapshotId, out var old) || Json(old) != Json(statistics))
                    _updates.Add(new TableUpdate.SetPartitionStatistics(statistics));
            foreach (var id in partitionBefore.Keys)
                if (!partitionAfter.ContainsKey(id) && kept.Contains(id))
                    _updates.Add(new TableUpdate.RemovePartitionStatistics(id));
        }

        /// <summary>As Java's builder records an expiry: each snapshot alone, then the statistics it took with it.</summary>
        private void RemovedSnapshots()
        {
            if (current is null)
                return;
            var kept = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));
            var statistics = BySnapshot(updated.Statistics, s => s.SnapshotId);
            var partitionStatistics = BySnapshot(updated.PartitionStatistics, s => s.SnapshotId);
            foreach (var snapshot in current.Snapshots)
            {
                var id = snapshot.SnapshotId;
                if (kept.Contains(id))
                    continue;
                _updates.Add(new TableUpdate.RemoveSnapshots([id]));
                if (current.Statistics?.Any(s => s.SnapshotId == id) == true && !statistics.ContainsKey(id))
                    _updates.Add(new TableUpdate.RemoveStatistics(id));
                if (current.PartitionStatistics?.Any(s => s.SnapshotId == id) == true && !partitionStatistics.ContainsKey(id))
                    _updates.Add(new TableUpdate.RemovePartitionStatistics(id));
            }
        }

        private void RemovedSpecsAndSchemas()
        {
            if (current is null)
                return;
            var specs = new HashSet<int>(updated.PartitionSpecs.Select(s => s.SpecId));
            var removedSpecs = current.PartitionSpecs.Select(s => s.SpecId).Where(id => !specs.Contains(id)).ToList();
            if (removedSpecs.Count > 0)
                _updates.Add(new TableUpdate.RemovePartitionSpecs(removedSpecs));

            var schemas = new HashSet<int>(updated.Schemas.Select(s => s.SchemaId));
            var removedSchemas = current.Schemas.Select(s => s.SchemaId).Where(id => !schemas.Contains(id)).ToList();
            if (removedSchemas.Count > 0)
                _updates.Add(new TableUpdate.RemoveSchemas(removedSchemas));
        }

        /// <summary>The table's refs, with <c>main</c> at the current snapshot when it lists none (as a v1 table's
        /// metadata may not).</summary>
        private static IReadOnlyDictionary<string, SnapshotRef> Refs(TableMetadata? metadata)
        {
            if (metadata is null)
                return new Dictionary<string, SnapshotRef>();
            if (metadata.Refs.Count > 0)
                return metadata.Refs;
            return metadata.CurrentSnapshotId is { } id && id >= 0
                ? new Dictionary<string, SnapshotRef> { [SnapshotRefs.MainBranch] = SnapshotRef.Branch(id) }
                : new Dictionary<string, SnapshotRef>();
        }

        /// <summary>The first entry for each snapshot (a table may list one twice; the server keeps one).</summary>
        private static Dictionary<long, T> BySnapshot<T>(IReadOnlyList<T>? items, Func<T, long> snapshotId)
        {
            var result = new Dictionary<long, T>();
            foreach (var item in items ?? [])
                if (!result.ContainsKey(snapshotId(item)))
                    result.Add(snapshotId(item), item);
            return result;
        }

        /// <summary>A value's JSON with object keys in order, so maps (a snapshot's summary) compare whatever order
        /// their writer kept.</summary>
        private static string Json<T>(T value) =>
            value is null ? "null" : Sorted(JsonNode.Parse(IcebergJsonSerializer.Serialize(value)))?.ToJsonString() ?? "null";

        private static JsonNode? Sorted(JsonNode? node) => node switch
        {
            JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
                .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value)))),
            JsonArray a => new JsonArray(a.Select(Sorted).ToArray()),
            _ => node?.DeepClone(),
        };

        private static ArgumentException Inexpressible(string what) =>
            new($"Cannot express this change as Iceberg table updates: {what}.", nameof(updated));
    }
}
