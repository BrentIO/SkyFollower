import { defineConfig } from "vitepress";
import { discoverComponents, discoverRunners, discoverTools } from "../scripts/discover.mjs";

const components = discoverComponents();
const runners = discoverRunners();
const tools = discoverTools();

// `shared` is a library, not a deployable component — it keeps its
// /components/shared URL but is listed under "Reference" in the sidebar.
const deployableComponents = components.filter((component) => component.name !== "shared");
const sharedComponent = components.find((component) => component.name === "shared");

export default defineConfig({
  title: "SkyFollower",
  description: "Documentation for the SkyFollower ADS-B tracking system",
  base: "/SkyFollower/",

  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: "/SkyFollower/favicon.svg" }],
    ["link", { rel: "icon", type: "image/png", sizes: "32x32", href: "/SkyFollower/favicon-32.png" }],
    ["link", { rel: "icon", type: "image/png", sizes: "16x16", href: "/SkyFollower/favicon-16.png" }],
    ["link", { rel: "icon", href: "/SkyFollower/favicon.ico", sizes: "48x48" }],
    ["link", { rel: "apple-touch-icon", href: "/SkyFollower/apple-touch-icon.png" }],
  ],

  vue: {
    template: {
      compilerOptions: {
        // @asyncapi/web-component registers this as a native custom element
        // at runtime (see docs/specs/AsyncApiViewer.vue) — tell Vue's
        // compiler not to try to resolve it as a component.
        isCustomElement: (tag) => tag === "asyncapi-component",
      },
    },
  },

  themeConfig: {
    logo: "/favicon.svg",

    // Stamped with the release version by deploy-docs.yaml, like specs/*.yaml.
    siteTitle: 'SkyFollower<small class=site-version>9999.99.99</small>',

    search: {
      provider: "local",
    },

    nav: [
      { text: "Getting Started", link: "/getting-started/" },
      { text: "AWS Configuration", link: "/aws-configuration" },
      { text: "Deployment", link: "/deployment/" },
      { text: "Rules & Areas", link: "/rules-and-areas/" },
      { text: "Architecture", link: "/architecture/" },
      { text: "Components", link: "/components/" },
      { text: "Data Runners", link: "/runners/" },
      { text: "Tools", link: "/tools/" },
    ],

    sidebar: [
      {
        text: "User Guide",
        items: [
          { text: "Getting Started", link: "/getting-started/" },
          { text: "AWS Configuration", link: "/aws-configuration" },
          { text: "Deployment", link: "/deployment/" },
          { text: "Rules & Areas", link: "/rules-and-areas/" },
        ],
      },
      {
        text: "Architecture",
        items: [
          { text: "Overview", link: "/architecture/" },
          { text: "Timing & Cadences", link: "/architecture/timing" },
          { text: "Local Development", link: "/architecture/local-development" },
        ],
      },
      {
        text: "Components",
        items: [
          { text: "Overview", link: "/components/" },
          ...deployableComponents.map((component) => ({
            text: component.title,
            link: `/components/${component.name}`,
          })),
        ],
      },
      {
        text: "Data Runners",
        collapsed: true,
        items: [
          { text: "Overview", link: "/runners/" },
          ...runners.map((runner) => ({
            text: runner.title,
            link: `/runners/${runner.name}`,
          })),
        ],
      },
      {
        text: "Tools",
        collapsed: true,
        items: [
          { text: "Overview", link: "/tools/" },
          ...tools.map((tool) => ({
            text: tool.title,
            link: `/tools/${tool.name}`,
          })),
        ],
      },
      {
        text: "Reference",
        items: [
          {
            text: "Specs",
            items: [
              { text: "MQTT Reference", link: "/specs/asyncapi" },
              { text: "OpenAPI", link: "/specs/openapi" },
            ],
          },
          { text: sharedComponent.title, link: `/components/${sharedComponent.name}` },
          { text: "Third-Party Notices", link: "/third-party-notices" },
        ],
      },
    ],

    socialLinks: [
      { icon: "github", link: "https://github.com/BrentIO/SkyFollower" },
    ],

    footer: {
      message:
        'Licensed under <a href="https://github.com/BrentIO/SkyFollower/blob/main/LICENSE">GPL-3.0-or-later</a>.',
    },
  },
});
