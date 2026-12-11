import type { APIRoute } from 'astro';
import schema from '../../../lightfin_engine/schema/lightfin.xml?raw';

export const GET: APIRoute = () =>
  new Response(schema, { headers: { 'Content-Type': 'application/xml; charset=utf-8' } });
