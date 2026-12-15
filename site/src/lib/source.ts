import { docs } from 'collections/server';
import { loader } from 'fumadocs-core/source';
import {
  Blocks,
  BookOpenText,
  Database,
  DatabaseZap,
  Gauge,
  House,
  ListTree,
  Puzzle,
  RefreshCw,
  Rocket,
  Terminal,
  Workflow,
  type LucideIcon,
} from 'lucide-react';
import { createElement } from 'react';
import { absoluteUrl, siteConfig } from '@/lib/site';

const icons: Record<string, LucideIcon> = {
  Blocks,
  BookOpenText,
  Database,
  DatabaseZap,
  Gauge,
  House,
  ListTree,
  Puzzle,
  RefreshCw,
  Rocket,
  Terminal,
  Workflow,
};

export const source = loader({
  baseUrl: '/',
  source: docs.toFumadocsSource(),
  icon(name) {
    const Icon = name ? icons[name] : undefined;
    return Icon ? createElement(Icon, { 'aria-hidden': true, strokeWidth: 1.5 }) : undefined;
  },
});

type SourcePage = (typeof source)['$inferPage'];

/** Returns the public, stable Markdown URL for an agent-readable page. */
export function getPageMarkdownUrl(page: SourcePage) {
  return {
    url: page.slugs.length === 0 ? '/index.md' : `${page.url}.md`,
  };
}

/** Returns the internal static route that generates a page's Markdown source. */
export function getGeneratedPageMarkdownUrl(page: SourcePage) {
  const segments = [...page.slugs, 'content.md'];

  return {
    segments,
    url: `/${['llms.mdx', ...segments].join('/')}`,
  };
}

export function getPageImageUrl(page: (typeof source)['$inferPage']) {
  const segments = [...page.slugs, 'image.png'];

  return {
    segments,
    url: `/${['og', ...segments].join('/')}`,
  };
}

/** Use the sidebar order for every export, with the landing page first. */
export function getAgentPageGroups() {
  const home = source.getPage([]);
  if (!home) throw new Error('Missing documentation home page.');

  const groups = [{ section: 'Overview', pages: [home] }];
  for (const node of source.getPageTree().children) {
    if (node.type === 'separator' && typeof node.name === 'string') {
      groups.push({ section: node.name, pages: [] });
    } else if (node.type === 'page') {
      const page = source.getNodePage(node);
      if (page && page.slugs.length > 0) groups[groups.length - 1].pages.push(page);
    }
  }

  return groups;
}

/** Link each sidebar section to the Markdown versions of its pages. */
export function getAgentIndex(heading: '##' | '###') {
  return getAgentPageGroups()
    .slice(1)
    .map(({ section, pages }) => {
      const links = pages.map(
        (page) =>
          `- [${page.data.title}](${absoluteUrl(getPageMarkdownUrl(page).url)}): ${page.data.description ?? ''}`,
      );
      return `${heading} ${section}\n\n${links.join('\n')}`;
    })
    .join('\n\n');
}

/** Returns clean standalone Markdown with canonical and source provenance. */
export async function getLLMText(page: SourcePage) {
  const content = await page.data.getText('processed');
  const body = page.slugs.length === 0 ? getAgentHomeMarkdown(content) : content;
  const processed = rewriteAgentLinks(rewriteAgentLayout(rewriteAgentCallouts(body))).trim();
  const sourceUrl = `${siteConfig.repository}/blob/main/site/content/docs/${page.path}`;

  return `# ${page.data.title}\n\n> ${page.data.description ?? ''}\n\n- Canonical HTML: ${absoluteUrl(page.url)}\n- Agent-readable Markdown: ${absoluteUrl(getPageMarkdownUrl(page).url)}\n- Source: ${sourceUrl}\n\n${processed}`;
}

function getAgentHomeMarkdown(content: string) {
  return `${siteConfig.projectStatus}

${content.trim()}

## Documentation map

${getAgentIndex('###')}

[Supabase Pipelines](${siteConfig.supabaseDocs}) is the managed version of Supabase ETL.`;
}

function rewriteAgentLinks(markdown: string) {
  return markdown.replace(
    /\]\(\/((?:guides|explanation|reference)\/[^)#]+?)\/?(#[^)]+)?\)/g,
    (_match, path: string, hash: string | undefined) =>
      `](${absoluteUrl(`/${path}.md`)}${hash ?? ''})`,
  );
}

function rewriteAgentCallouts(markdown: string) {
  return markdown.replace(
    /<Callout\b([^>]*)>\s*([\s\S]*?)\s*<\/Callout>/g,
    (_match, attributes: string, body: string) => {
      const title = attributes.match(/\btitle="([^"]+)"/)?.[1];
      const quotedBody = body
        .trim()
        .split('\n')
        .map((line) => (line.length > 0 ? `> ${line.trimStart()}` : '>'))
        .join('\n');

      return title ? `> **${title}**\n>\n${quotedBody}` : quotedBody;
    },
  );
}

function rewriteAgentLayout(markdown: string) {
  return markdown
    .replace(/^\s*<div className="fd-(?:steps|step)">\s*$/gm, '')
    .replace(/^\s*<\/div>\s*$/gm, '')
    .replace(/^ {4}/gm, '');
}
