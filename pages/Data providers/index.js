const providersQuery = `{
  DataProviders(orderby: { acronym: ASC }) {
    acronym
    name
    stagingArea
  }
}`;

async function fetchProviders() {
  const response = await fetch("/erdera-public/api/graphql", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query: providersQuery }),
  });
  const result = await response.json();
  if (!response.ok || result.errors) {
    throw new Error(JSON.stringify(result.errors ?? response.status));
  }
  return result.data.DataProviders ?? [];
}

function createElement(tag, className, text) {
  const element = document.createElement(tag);
  element.className = className;
  if (text) {
    element.textContent = text;
  }
  return element;
}

function createProviderCard(provider) {
  const card = createElement("div", "card");
  const body = createElement("div", "card-body");
  body.append(
    createElement("h5", "card-title", provider.acronym),
    createElement("p", "card-text", provider.name)
  );
  if (provider.stagingArea) {
    const link = createElement("a", "btn btn-primary", "View");
    link.href = `../../${encodeURIComponent(provider.stagingArea)}/pages/#/Submit`;
    body.append(link);
  }
  card.append(body);
  return card;
}

const providerGrid = document.getElementById("provider-grid");

fetchProviders()
  .then((providers) => {
    providerGrid.replaceChildren(...providers.map(createProviderCard));
  })
  .catch((error) => {
    console.error("Unable to load the data providers", error);
    providerGrid.replaceChildren(
      createElement(
        "p",
        "text-center",
        "The list of data providers could not be loaded. Please try again later."
      )
    );
  });
