/**
 * POST /mcp/google/v1: the MCP server submitted to Google's app directory
 * (Gemini and Search). The address carries a version because Google freezes
 * the tool list it reviewed: see functions/_lib/mcp_google.js.
 */
import { notAStream, onRequestDelete, onRequestOptions, servePost } from '../../mcp.js';
import { GOOGLE_PROFILE } from '../../_lib/mcp_google.js';

export { onRequestDelete, onRequestOptions };
export const onRequestGet = () => notAStream(GOOGLE_PROFILE);
export const onRequestPost = context => servePost(context, GOOGLE_PROFILE);
