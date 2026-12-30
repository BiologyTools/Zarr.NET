using System.Text.Json.Serialization;

namespace ZarrNET;

/// <summary>Metadata for reflection-free Zarr v3 document parsing.</summary>
[JsonSerializable(typeof(ZarrJsonDocument))]
internal partial class ZarrJsonSerializerContext : JsonSerializerContext;
